#include "physical_session_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "../shared/fixed_source.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include "region_copy.hpp"
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <lemo/native_planning/state.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

p::OutputRef NativePlanningSession::Impl::source(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                    const std::vector<uint32_t> &path) {
    auto &get = op.Cast<d::LogicalGet>();
    if (!get.children.empty() || get.dynamic_filters || get.table_filters.HasFilters())
        unavailable("scan-dependent/dynamic-filter source regions are not connected");
    const auto actual = native_fragment_sources(op);
    require(actual.size() == 1, "Source region must have exactly one registered source proxy");
    const auto port = actual.front().port;
    const auto found = proxies.find(port);
    require(found != proxies.end(), "logical Get references an undeclared source proxy");
    const auto &definition = found->second;
    const auto &fixed = fixed_sources.at(port);
    const auto bindings = op.GetColumnBindings();
    const auto types = op.types;
    require(types.size() == bindings.size(), "Source native output dimensions");
    p::Columns columns;
    std::vector<uint32_t> positions;
    for (size_t i = 0; i < bindings.size(); ++i) {
        const auto &index = get.GetColumnIndex(bindings[i]);
        if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren())
            unavailable("virtual/nested source columns are not connected");
        const auto position = index.GetPrimaryIndex();
        require(position < definition.schema.size(), "native source column outside fixed schema");
        const auto &field = definition.schema[position];
        require(types[i].EqualsIncludingCollation(decode_duckdb_type(field.type)), "native source output type differs from fixed schema");
        auto value = allocate_id<p::ValueId>(next_value);
        for (size_t previous = 0; previous < i; ++previous)
            if (bindings[previous] == bindings[i]) { value = columns[previous].value; break; }
        columns.push_back({value, field.name, types[i], field.nullable,
            p::ValueRole::Business, comparison(op.types[i])});
        positions.push_back(static_cast<uint32_t>(position));
    }
    const auto id = allocate_id<p::NodeId>(next_node);
    const auto source_id = allocate_id<p::SourceId>(next_source);
    const auto ref = region_id();
    p::NodeDescription description{id, {}, {output(columns)}, {ref}, {{}, "native fixed-source occurrence"}};
    p::FixedSource binding;
    binding.id = source_id;
    binding.identity = definition.identity;
    binding.snapshot = fixed.snapshot;
    binding.columns = columns;
    binding.empty = fixed.empty_source;
    binding.parquet_read_schema=fixed.parquet_read_schema;
    binding.ranges = native_query_detail::fixed_source_ranges(fixed, definition.schema);
    draft.add_source(std::move(binding));
    draft.add_node(std::make_unique<p::SourceNode>(description, p::SourceSpec{source_id}));
    p::PhysicalEstimate estimate;
    estimate.origin = "fixed-source";
    if (fixed.statistics) {
        if (fixed.statistics->rows_known) {
            estimate.rows = fixed.statistics->rows;
            estimate.row_upper = fixed.statistics->rows;
        }
        if (fixed.statistics->data_bytes_known) {
            estimate.bytes = fixed.statistics->data_bytes;
            estimate.stored_bytes = fixed.statistics->data_bytes;
        }
    }
    // Source columns may already have been pruned by DuckDB. Scale using
    // the complete physical source schema, not a SQL alias or source count.
    p::Columns full_columns;
    for (size_t position = 0; position < definition.schema.size(); ++position) {
        const auto &field = definition.schema[position];
        p::PhysicalColumn column; column.type = decode_duckdb_type(field.type);
        const auto projected = std::find(positions.begin(), positions.end(), position);
        column.value = projected == positions.end() ? allocate_id<p::ValueId>(next_value) :
            columns[static_cast<size_t>(projected - positions.begin())].value;
        column.nullable = field.nullable;
        column.comparison = comparison(column.type);
        if (fixed.statistics) {
            const auto statistics = fixed.statistics->columns.find(field.id);
            if (statistics != fixed.statistics->columns.end() && statistics->second.type == field.type &&
                statistics->second.average_width)
                estimate.average_widths[column.value] = *statistics->second.average_width;
        }
        full_columns.push_back(std::move(column));
    }
    estimate = p::project_physical_estimate(estimate, full_columns, columns, false);
    estimate.origin = "fixed-source/" + estimate.origin;
    log_planning_decision("source_statistics","physical_source_estimate",[&](LogRecord &record) {
        record.field("node_id",id.value).field("source_id",source_id.value)
            .field("source_port",uint64_t(definition.port)).field("estimate_origin",estimate.origin);
        if(estimate.bytes)record.field("bytes",*estimate.bytes);
        else record.field("bytes_unavailable",estimate.bytes_unavailable);
    });
    draft.set_estimate({id, 0}, std::move(estimate));
    source_bindings.push_back({source_id, definition, std::move(positions)});
    NativeLogicalPlan body;
    connection->context->RunFunctionInTransaction([&] {
        body = native_plan(op.Copy(*connection->context), columns);
    });
    NativeRegionInfo info{ref, id, description.outputs, {}, {}};
    remember(std::move(info), std::move(body), bindings);
    return {id, 0};
}

void NativePlanningSession::Impl::cut_region(d::LogicalOperator &op, const p::NodeDescription &description,
                const std::vector<uint32_t> &path) {
    const auto ref = description.regions.front();
    NativeRegionInfo info{ref, description.id, description.outputs, {}, {}};
    for (size_t side = 0; side < description.inputs.size(); ++side) {
        const auto &input = description.inputs[side];
        require(!input.columns.empty(), "zero-width region input is not connected");
        require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "native region port exhausted");
        NativeFragmentSource proxy; proxy.port = next_proxy++;
        proxy.identity = "physical-region-input-" + std::to_string(session.value) + "-" + std::to_string(proxy.port);
        for (size_t i = 0; i < input.columns.size(); ++i) {
            proxy.names.push_back("__physical_input_" + std::to_string(i));
            proxy.types.push_back(op.children.at(side)->types.at(i));
        }
        register_native_fragment_source(*connection, proxy);
        info.inputs.push_back({input.port, input.producer, std::move(proxy)});
    }
    // Relation construction binds its columns and locks ClientContext.
    // Build parsed proxies before entering the transaction's context lock.
    d::vector<d::unique_ptr<d::QueryNode>> proxy_queries;
    for (const auto &input : info.inputs)
        proxy_queries.push_back(connection->TableFunction(native_source_function(input.proxy.port))->GetQueryNode());
    NativeLogicalPlan body;
    connection->context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection->context);
        d::LogicalPlanStatement statement(copy_region_node(op, *connection->context));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        auto copied = std::move(bound.plan);
        require(copied && copied->children.size() == description.inputs.size(), "native region input arity");
        for (size_t side = 0; side < description.inputs.size(); ++side) {
            const auto &input = description.inputs[side];
            const auto before = op.children[side]->GetColumnBindings();
            auto &query = proxy_queries[side];
            auto child_binder = d::Binder::CreateBinder(*connection->context, binder.get());
            auto child = child_binder->Bind(*query); child.plan->ResolveOperatorTypes();
            const auto bindings = child.plan->GetColumnBindings();
            require(before.size() == bindings.size() && bindings.size() == input.columns.size(),
                "native region boundary binding dimensions");
            d::BindingReplacementGraph replacements;
            for (size_t i = 0; i < before.size(); ++i) {
                bool repeated = false;
                for (size_t j = 0; j < i; ++j) repeated |= before[j] == before[i];
                if (!repeated) replacements.Add(before[i], bindings[i]);
                info.bindings.push_back({ref, {input.producer, static_cast<uint32_t>(i), input.columns[i].value},
                    bindings[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
            }
            copied->children[side] = std::move(child.plan);
            d::ColumnBindingRewrite::ApplyToChild(copied, side, before, replacements);
        }
        copied->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection->context, copied);
        require(copied->types == op.types, "native region cut changed output types");
        body = native_plan(std::move(copied), description.outputs.front().columns);
    });
    remember(std::move(info), std::move(body), op.GetColumnBindings());
}

p::NodeDescription NativePlanningSession::Impl::describe(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                            p::Columns columns, p::DraftPhysicalPlan &draft) {
    p::NodeDescription description;
    description.id = allocate_id<p::NodeId>(next_node);
    description.outputs = {output(std::move(columns))}; description.regions = {region_id()};
    description.logical.reason = "native " + op.GetName();
    for (size_t side = 0; side < parents.size(); ++side) {
        p::InputPort input; input.port = static_cast<uint32_t>(side); input.producer = parents[side];
        input.columns = draft.plan().output(parents[side]).columns;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
        description.inputs.push_back(std::move(input));
    }
    const auto bindings=op.GetColumnBindings();
    for (size_t i=0;i<bindings.size();++i)
        if (row_witnesses.count(bindings[i])) description.outputs.front().columns[i].role=p::ValueRole::RowWitness;
    return description;
}

p::PhysicalValueRef NativePlanningSession::Impl::value_ref(const d::Expression &expression, d::LogicalOperator &child,
                             p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
    if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF)
        unavailable("physical key requires a materialized direct column");
    const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
    if (ref.Depth()) unavailable("correlated physical key");
    const auto bindings = child.GetColumnBindings();
    const auto &columns = draft.plan().output(parent).columns;
    for (size_t i = 0; i < bindings.size(); ++i) if (bindings[i] == ref.Binding())
        return {parent, static_cast<uint32_t>(i), columns.at(i).value};
    throw p::InvalidPhysicalPlan("key outside native child domain");
}

p::Columns NativePlanningSession::Impl::inherited_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                             const p::DraftPhysicalPlan &draft) {
    p::Columns columns;
    for (auto binding : op.GetColumnBindings()) {
        const p::PhysicalColumn *found = nullptr;
        for (size_t side = 0; side < parents.size(); ++side) {
            const auto bindings = op.children[side]->GetColumnBindings();
            const auto &source = draft.plan().output(parents[side]).columns;
            for (size_t i = 0; i < bindings.size(); ++i)
                if (bindings[i] == binding) { require(!found, "ambiguous native output binding"); found = &source.at(i); break; }
        }
        require(found != nullptr, "native output is not inherited"); columns.push_back(*found);
    }
    return columns;
}

p::JoinType NativePlanningSession::Impl::physical_join_type(d::JoinType type) {
    switch (type) {
    case d::JoinType::INNER: return p::JoinType::Inner;
    case d::JoinType::LEFT: return p::JoinType::Left;
    case d::JoinType::RIGHT: return p::JoinType::Right;
    case d::JoinType::OUTER: return p::JoinType::Full;
    case d::JoinType::SEMI: return p::JoinType::LeftSemi;
    case d::JoinType::ANTI: return p::JoinType::LeftAnti;
    case d::JoinType::RIGHT_SEMI: return p::JoinType::RightSemi;
    case d::JoinType::RIGHT_ANTI: return p::JoinType::RightAnti;
    default: unavailable("Join closure requires ClosedSubquery");
    }
}

p::Columns NativePlanningSession::Impl::join_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                        const p::DraftPhysicalPlan &draft, d::JoinType type) {
    auto columns = inherited_columns(op, parents, draft);
    const auto bindings = op.GetColumnBindings();
    const auto left = op.children[0]->GetColumnBindings();
    const auto right = op.children[1]->GetColumnBindings();
    std::vector<std::pair<d::ColumnBinding, p::ValueId>> extended;
    for (size_t i = 0; i < bindings.size(); ++i) {
        const bool from_left = std::find(left.begin(), left.end(), bindings[i]) != left.end();
        const bool from_right = std::find(right.begin(), right.end(), bindings[i]) != right.end();
        require(from_left != from_right, "Join output has no unique input binding");
        const bool null_extended = (from_left && (type == d::JoinType::RIGHT || type == d::JoinType::OUTER)) ||
            (from_right && (type == d::JoinType::LEFT || type == d::JoinType::OUTER));
        if (!null_extended) continue;
        auto found = std::find_if(extended.begin(), extended.end(),
            [&](const auto &entry) { return entry.first == bindings[i]; });
        if (found == extended.end()) {
            extended.emplace_back(bindings[i], allocate_id<p::ValueId>(next_value));
            found = extended.end() - 1;
        }
        // NULL extension is a new bound value, including when the source
        // column was nullable already. Preserved/semi/anti outputs retain
        // their original value identity and nullability.
        columns[i].value = found->second;
        columns[i].nullable = true;
    }
    return columns;
}

p::HashContract NativePlanningSession::Impl::hash(const p::PhysicalColumn &column) {
    return {"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {column.type}, {column.comparison}};
}

p::SortKeys NativePlanningSession::Impl::remap_order(p::SortKeys keys, p::OutputRef target, const p::Columns &columns) {
    for (auto &key : keys) {
        auto found = std::find_if(columns.begin(), columns.end(), [&](const p::PhysicalColumn &column) {
            return column.value == key.value.value;
        });
        if (found == columns.end()) unavailable("hidden order key must be retained through the physical boundary");
        key.value = {target, static_cast<uint32_t>(found - columns.begin()), key.value.value};
    }
    return keys;
}

p::JoinInputEstimates NativePlanningSession::Impl::join_input_estimates(const p::NodeDescription &node, const p::PhysicalPlan &plan) const {
    p::JoinInputEstimates estimates{};
    for (size_t side = 0; side < estimates.size(); ++side) {
        const auto found = plan.estimates().find(node.inputs.at(side).producer);
        if (found != plan.estimates().end()) estimates[side] = &found->second;
    }
    return estimates;
}

p::PhysicalNodePtr NativePlanningSession::Impl::build_nested_loop_join(p::NodeDescription description, p::JoinType type,
    p::RegionRef predicate, const p::PhysicalPlan &plan) {
    require(bool(join_construction.non_equi), "non-equi Join requires a planning selector");
    auto choice = join_construction.non_equi(description, type, join_input_estimates(description, plan));
    const auto build = choice.selection.build_port;
    if (choice.record_diagnostic) join_choices.emplace(description.id, std::move(choice.selection));
    return p::make_partitioned_nested_loop_join(std::move(description), type, predicate, build);
}

p::OutputRef NativePlanningSession::Impl::relational(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    const auto type = op.type;
    p::Columns columns;
    p::AggregateSpec aggregate_spec;
    if (type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        auto &aggregate = op.Cast<d::LogicalAggregate>();
        const bool grouping_sets = !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1 ||
            (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size());
        if (!grouping_sets && !aggregate.grouping_sets.empty()) {
            const auto &set = aggregate.grouping_sets.front();
            if (set.size() != aggregate.groups.size()) unavailable("partial grouping set");
            for (size_t i = 0; i < aggregate.groups.size(); ++i)
                if (!set.count(d::ProjectionIndex(i))) unavailable("nonordinary grouping set");
        }
        for (auto &group : aggregate.groups) {
            auto key = value_ref(*group, *op.children.front(), parents.front(), draft);
            aggregate_spec.groups.push_back(key);
            auto column = draft.plan().output(key.output).columns[key.ordinal];
            if (grouping_sets) column.nullable = true;
            columns.push_back(std::move(column));
        }
        const auto types = boundary_types(op);
        for (size_t i = 0; i < aggregate.expressions.size(); ++i) {
            auto &expression = *aggregate.expressions[i];
            if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE)
                unavailable("aggregate expression class");
            const auto nonnull = aggregate_nonnull(expression.Cast<d::BoundAggregateExpression>());
            const auto ordinal = columns.size();
            columns.push_back({allocate_id<p::ValueId>(next_value), "__aggregate_" + std::to_string(i),
                types.at(ordinal), !nonnull, boundary_role(op.types[ordinal]), comparison(op.types[ordinal])});
        }
        for (size_t i = columns.size(); i < types.size(); ++i)
            columns.push_back({allocate_id<p::ValueId>(next_value), "__grouping_" + std::to_string(i),
                types[i], false, boundary_role(op.types[i]), comparison(op.types[i])});
        for (size_t i = 0; i < columns.size(); ++i) if (op.types[i].IsAggregateState())
            aggregate_spec.states.push_back({"v2.0.0", native_state_type_identity(op.types[i]),
                std::string("CSPARK_NATIVE_IO_1:") + native_fragment_build_id, {}, {columns[i]}});
        aggregate_spec.buckets = buckets;
        if (!grouping_sets && !aggregate_spec.groups.empty()) {
            p::HashContract contract{"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {}, {}};
            for (const auto &key : aggregate_spec.groups) {
                const auto &native_type = op.children.front()->types[key.ordinal];
                if (!native_join_hash_type(native_type, true) &&
                    !(native_routing_value_type(native_type) && !native_type.IsAggregateState())) unavailable("group hash type: " + native_type.ToString());
                const auto &column = draft.plan().output(key.output).columns[key.ordinal];
                contract.key_types.push_back(column.type);
                contract.comparisons.push_back(column.comparison);
            }
            aggregate_spec.hash = std::move(contract);
        }
    } else columns = inherited_columns(op, parents, draft);
    auto description = describe(op, parents, std::move(columns), draft);
    const auto ref = description.regions.front(); const p::OutputRef result{description.id, 0};
    p::SortKeys order;
    p::PhysicalNodePtr node;
    if (type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        auto &join = op.Cast<d::LogicalComparisonJoin>();
        p::JoinSpec spec;
        spec.type = physical_join_type(join.join_type);
        description.outputs.front().columns = join_columns(op, parents, draft, join.join_type);
        spec.predicate = ref; spec.buckets = buckets;
        for (auto &condition : join.conditions) {
            if (!condition.IsComparison() || (condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL &&
                condition.GetComparisonType() != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)) continue;
            const auto &lhs = condition.GetLHS();
            const auto &rhs = condition.GetRHS();
            if (lhs.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                rhs.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                lhs.GetReturnType() != rhs.GetReturnType() ||
                !native_join_hash_type(lhs.GetReturnType(), true)) continue;
            auto left = value_ref(lhs, *op.children[0], parents[0], draft);
            auto right = value_ref(rhs, *op.children[1], parents[1], draft);
            spec.keys.push_back({left, right, condition.GetComparisonType() == d::ExpressionType::COMPARE_EQUAL ? p::EqualityMode::Ordinary : p::EqualityMode::NotDistinct});
            const auto &column=draft.plan().output(left.output).columns[left.ordinal];
            if(spec.keys.size()==1) spec.hash=hash(column);
            else { spec.hash.key_types.push_back(column.type); spec.hash.comparisons.push_back(column.comparison); }
        }
        if(spec.keys.empty() && join.join_type==d::JoinType::OUTER && !join.conditions.empty() &&
            // The decomposition depends on complete native predicate evaluation,
            // not on inequality: an equality without an admitted Hash key
            // has the same unmatched-row ownership requirements.
            std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}) &&
            !op.HasSideEffects() && !op.HasVolatileExpressions()) return partitioned_full_join(op,parents,draft,path);
        const bool partitioned_non_equi = spec.keys.empty() && !join.conditions.empty() &&
            std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}) &&
            (join.join_type==d::JoinType::INNER || join.join_type==d::JoinType::LEFT || join.join_type==d::JoinType::RIGHT ||
             join.join_type==d::JoinType::SEMI || join.join_type==d::JoinType::ANTI) && !op.HasSideEffects() &&
            // A proven scalar boundary retains its cardinality guard in a
            // separate input. The Join's own predicate was checked by the
            // selector and the fragment will recheck the cut computation.
            (!op.HasVolatileExpressions() || separable_scalar_ancestors.count(&op));
        if (partitioned_non_equi) {
            node = build_nested_loop_join(std::move(description), spec.type, ref, draft.plan());
        } else if (spec.keys.empty()) {
            if (spec.type == p::JoinType::Full)
                unavailable("FULL JOIN has no safe distributed plan: unsupported comparison domain");
            unavailable("JOIN has no safe distributed plan: unsupported comparison domain");
        } else {
            require(bool(join_construction.equi), "equi Join requires a planning selector");
            auto choice = join_construction.equi(description, spec, join_input_estimates(description, draft.plan()));
            const auto build_port = choice.selection.build_port;
            if (choice.record_diagnostic) join_choices.emplace(description.id, std::move(choice.selection));
            if (build_port) {
                node = p::make_broadcast_join(std::move(description), std::move(spec), *build_port);
            } else {
                for (auto &input : description.inputs) input.domain = p::ConsumptionDomain::CoPartitioned;
                node = std::make_unique<p::HashPartitionedJoinNode>(description, std::move(spec));
            }
        }
    } else if (type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        aggregate_spec.computation = ref;
        auto &aggregate = op.Cast<d::LogicalAggregate>();
        const bool grouped_sets = !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1 ||
            (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size());
        if (grouped_sets) {
            description.inputs.front().domain = p::ConsumptionDomain::Complete;
            p::GroupingSetsSpec spec; spec.aggregate = std::move(aggregate_spec);
            for (const auto &set : aggregate.grouping_sets) {
                std::vector<uint32_t> keys; for (auto index : set) keys.push_back(index.GetIndexUnsafe());
                spec.sets.push_back(std::move(keys));
            }
            // DuckDB's PhysicalHashAggregate expands an implicit ordinary
            // GROUP BY into the full key set before executing GROUPING().
            if (spec.sets.empty()) {
                spec.sets.emplace_back();
                for (uint32_t i = 0; i < aggregate.groups.size(); ++i) spec.sets.back().push_back(i);
            }
            for (const auto &function : aggregate.grouping_functions) {
                std::vector<uint32_t> keys; for (auto index : function) keys.push_back(index.GetIndexUnsafe());
                spec.grouping_functions.push_back(std::move(keys));
            }
            for (size_t i = 0; i < aggregate.groups.size(); ++i)
                spec.synthetic_null_outputs.push_back(description.outputs.front().columns[i].value);
            node = std::make_unique<p::GroupingSetsAggregateNode>(description, std::move(spec));
        } else {
            description.inputs.front().domain = aggregate_spec.groups.empty() ?
                p::ConsumptionDomain::Complete : p::ConsumptionDomain::CoPartitioned;
            node = std::make_unique<p::CompleteAggregateNode>(description, std::move(aggregate_spec));
        }
    } else if (type == d::LogicalOperatorType::LOGICAL_ORDER_BY || type == d::LogicalOperatorType::LOGICAL_TOP_N) {
        const auto &native_order = type == d::LogicalOperatorType::LOGICAL_ORDER_BY ?
            op.Cast<d::LogicalOrder>().orders : op.Cast<d::LogicalTopN>().orders;
        for (const auto &key : native_order) {
            if ((key.type != d::OrderType::ASCENDING && key.type != d::OrderType::DESCENDING) ||
                (key.null_order != d::OrderByNullType::NULLS_FIRST && key.null_order != d::OrderByNullType::NULLS_LAST))
                unavailable("unresolved ordering policy");
            auto value = value_ref(*key.expression, *op.children.front(), parents.front(), draft);
            const auto &column = draft.plan().output(value.output).columns[value.ordinal];
            order.push_back({value, key.type == d::OrderType::DESCENDING,
                key.null_order == d::OrderByNullType::NULLS_FIRST, column.comparison});
        }
        description.inputs.front().domain = p::ConsumptionDomain::Complete;
        if (type == d::LogicalOperatorType::LOGICAL_TOP_N) {
            const auto &top = op.Cast<d::LogicalTopN>();
            p::TopNSpec spec; spec.order = {order, p::OrderScope::Global};
            spec.slice.limit = top.limit; spec.slice.offset = top.offset; spec.slice.required_order = order;
            node = std::make_unique<p::TopNNode>(description, std::move(spec));
        } else node = std::make_unique<p::SortNode>(description, p::OrderSpec{order, p::OrderScope::Global});
    } else if (type == d::LogicalOperatorType::LOGICAL_LIMIT) {
        auto &limit = op.Cast<d::LogicalLimit>();
        if (limit.unpruned_offset.IsValid()) unavailable("scan-pruned offset");
        p::SliceSpec spec;
        auto constant = [&](const d::BoundLimitNode &value) -> std::optional<uint64_t> {
            if (value.Type() == d::LimitNodeType::UNSET) return {};
            if (value.Type() != d::LimitNodeType::CONSTANT_VALUE) unavailable("dynamic/percentage Limit");
            return value.GetConstantValue();
        };
        spec.limit = constant(limit.limit_val); spec.offset = constant(limit.offset_val).value_or(0);
        order = semantic_order[parents.front()]; spec.required_order = order;
        description.inputs.front().domain = p::ConsumptionDomain::Complete;
        node = std::make_unique<p::LimitNode>(description, std::move(spec));
    } else unavailable("unconnected relational constructor");
    semantic_order[result] = remap_order(std::move(order), result, node->outputs().front().columns);
    cut_region(op, node->description(), path);
    if (node->kind() == p::PhysicalNodeKind::CompleteAggregate)
        regions.at(ref.region).info.state_signatures =
            dynamic_cast<const p::CompleteAggregateNode &>(*node).parameters().states;
    if (node->kind() == p::PhysicalNodeKind::PartialAggregate) {
        regions.at(ref.region).info.state_signatures =
            dynamic_cast<const p::PartialAggregateNode &>(*node).parameters().states;
        regions.at(ref.region).info.aggregate_phase = p::PhysicalNodeKind::PartialAggregate;
    }
    freeze_computation(*node);
    if (node->kind() == p::PhysicalNodeKind::GroupingSetsAggregate)
        regions.at(node->description().regions.front().region).info.grouping_sets =
            dynamic_cast<const p::GroupingSetsAggregateNode &>(*node).parameters();
    draft.add_node(std::move(node));
    if (type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        const auto join_type = op.Cast<d::LogicalComparisonJoin>().join_type;
        if (join_type == d::JoinType::INNER) {
            p::PhysicalEstimate estimate;
            bool supported_inputs = true;
            for (const auto &parent : parents) {
                const auto input = draft.plan().estimates().find(parent);
                supported_inputs &= input != draft.plan().estimates().end() &&
                    (input->second.rows || input->second.row_upper || input->second.estimated_rows);
                if (input != draft.plan().estimates().end())
                    estimate.average_widths.insert(input->second.average_widths.begin(),input->second.average_widths.end());
            }
            if (supported_inputs && op.has_estimated_cardinality)
                estimate = p::with_physical_cardinality(std::move(estimate),op.estimated_cardinality,
                    draft.plan().output(result).columns,"duckdb-2.0.0/optimized-inner-join");
            else estimate.bytes_unavailable = supported_inputs ? "missing-native-cardinality" : "missing-input-cardinality";
            draft.set_estimate(result,std::move(estimate));
        }
        // Spark SizeInBytesOnlyStatsPlanVisitor.visitJoin: Semi/Anti cannot
        // multiply the preserved side. Keep its size estimate, not its exact count.
        if (join_type == d::JoinType::SEMI || join_type == d::JoinType::ANTI ||
            join_type == d::JoinType::RIGHT_SEMI || join_type == d::JoinType::RIGHT_ANTI) {
            const size_t side = join_type == d::JoinType::RIGHT_SEMI || join_type == d::JoinType::RIGHT_ANTI ? 1 : 0;
            const auto estimate = draft.plan().estimates().find(parents[side]);
            if (estimate != draft.plan().estimates().end())
                draft.set_estimate(result, p::project_physical_estimate(estimate->second,
                    draft.plan().output(parents[side]).columns, draft.plan().output(result).columns, true));
        }
    }
    return result;
}

p::OutputRef NativePlanningSession::Impl::local(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                   const std::vector<uint32_t> &path) {
    const auto &parent_output = draft.plan().output(parent);
    const auto child_bindings = op.children.front()->GetColumnBindings();
    const auto direct_input_nonnull = [&](const d::Expression &expression) -> std::optional<bool> {
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return std::nullopt;
        const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
        if (ref.Depth()) return std::nullopt;
        return !bound_column(child_bindings, ref.Binding(), parent_output.columns).nullable;
    };
    const auto original_bindings = op.GetColumnBindings();
    const auto types = boundary_types(op);
    require(types.size() == original_bindings.size(), "local native output dimensions");
    p::Columns columns;
    for (size_t i = 0; i < types.size(); ++i) {
        const p::PhysicalColumn *inherited = nullptr;
        if (op.type == d::LogicalOperatorType::LOGICAL_FILTER) {
            inherited = &bound_column(child_bindings, original_bindings[i], parent_output.columns);
        } else {
            require(i < op.expressions.size(), "projection output has no expression");
            const auto &expression = *op.expressions[i];
            if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
                const auto &column = expression.Cast<d::BoundColumnRefExpression>();
                if (column.Depth()) unavailable("unclosed correlated projection");
                inherited = &bound_column(child_bindings, column.Binding(), parent_output.columns);
            }
        }
        if (inherited) {
            require(inherited->type == types[i], "direct native reference changes its type");
            columns.push_back(*inherited);
        } else {
            const auto &expression = *op.expressions[i];
            bool nonnull = intrinsic_nonnull(expression);
            if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_OPERATOR &&
                expression.GetExpressionType() == d::ExpressionType::OPERATOR_COALESCE) {
                for (const auto &argument : expression.Cast<d::BoundOperatorExpression>().GetChildren()) {
                    if (argument->GetReturnType() != expression.GetReturnType()) continue;
                    if (intrinsic_nonnull(*argument) || direct_input_nonnull(*argument).value_or(false)) {
                        nonnull = true;
                        break;
                    }
                }
            }
            if (builtin_bigint_add(expression)) {
                nonnull = true;
                for (const auto &argument : expression.Cast<d::BoundFunctionExpression>().GetChildren()) {
                    if (!intrinsic_nonnull(*argument) && !direct_input_nonnull(*argument).value_or(false)) {
                        nonnull = false;
                        break;
                    }
                }
            }
            if (builtin_count_state_finalize(expression, count_finalizer)) {
                const auto &child = *expression.Cast<d::BoundFunctionExpression>().GetChildren()[0];
                nonnull = direct_input_nonnull(child).value_or(nonnull);
            }
            if (builtin_integer_narrowing(expression)) {
                const auto &child = d::BoundCastExpression::Child(expression.Cast<d::BoundFunctionExpression>());
                nonnull = direct_input_nonnull(child).value_or(nonnull);
            }
            columns.push_back({allocate_id<p::ValueId>(next_value), "__physical_" + std::to_string(i),
                types[i], !nonnull,
                boundary_role(op.types[i]), comparison(op.types[i])});
        }
    }
    for (size_t i=0;i<original_bindings.size();++i)
        if (row_witnesses.count(original_bindings[i])) columns[i].role=p::ValueRole::RowWitness;
    auto description = describe(op, {parent}, columns, draft);
    const auto ref = description.regions.front();
    const p::OutputRef result{description.id, 0};
    const auto step = op.type == d::LogicalOperatorType::LOGICAL_FILTER ?
        p::LocalStepKind::Filter : p::LocalStepKind::Project;
    p::LocalRegionSpec spec; spec.steps = {{step, ref}};
    const auto &input_order = semantic_order[parent];
    if (!order_stops.count(&op) && !input_order.empty()) {
        spec.input_order = input_order;
        spec.partitioned_order = true;
        description.inputs.front().domain = p::ConsumptionDomain::PerPartition;
        semantic_order[result] = remap_order(input_order, result, columns);
    } else semantic_order[result] = {};
    auto node = std::make_unique<p::PartitionLocalNode>(description, std::move(spec));
    cut_region(op, description, path); freeze_computation(*node); draft.add_node(std::move(node));
    const auto estimate = draft.plan().estimates().find(parent);
    if (estimate != draft.plan().estimates().end()) {
        auto output_estimate = p::project_physical_estimate(estimate->second,parent_output.columns,
            columns,op.type == d::LogicalOperatorType::LOGICAL_FILTER);
        if (op.type == d::LogicalOperatorType::LOGICAL_FILTER && estimate->second.estimated_rows &&
            op.has_estimated_cardinality)
            output_estimate = p::with_physical_cardinality(std::move(output_estimate),op.estimated_cardinality,
                columns,"duckdb-2.0.0/optimized-filter");
        draft.set_estimate(result,std::move(output_estimate));
    }
    return result;
}

p::OutputRef NativePlanningSession::Impl::extended(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                      p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    const auto type = op.type;
    p::Columns columns;
    if (type == d::LogicalOperatorType::LOGICAL_DISTINCT) columns = inherited_columns(op, parents, draft);
    else if (type == d::LogicalOperatorType::LOGICAL_ANY_JOIN)
        columns = join_columns(op, parents, draft, op.Cast<d::LogicalAnyJoin>().join_type);
    else if (type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT) columns = inherited_columns(op, parents, draft);
    else {
        const auto types = boundary_types(op);
        for (size_t i = 0; i < types.size(); ++i) {
            if (type == d::LogicalOperatorType::LOGICAL_WINDOW && i < op.children[0]->types.size())
                columns.push_back(draft.plan().output(parents[0]).columns.at(i));
            else {
                bool nullable = true;
                if (type == d::LogicalOperatorType::LOGICAL_UNION) {
                    nullable = false;
                    for (const auto parent : parents)
                        nullable = nullable || draft.plan().output(parent).columns.at(i).nullable;
                }
                if(type==d::LogicalOperatorType::LOGICAL_EXCEPT || type==d::LogicalOperatorType::LOGICAL_INTERSECT) {
                    const auto left=draft.plan().output(parents.at(0)).columns.at(i).nullable;
                    const auto right=draft.plan().output(parents.at(1)).columns.at(i).nullable;
                    nullable=type==d::LogicalOperatorType::LOGICAL_EXCEPT?left:left && right;
                }
                if (type == d::LogicalOperatorType::LOGICAL_GET)
                    nullable = !native_generator_output_nonnull(op, i);
                if (type == d::LogicalOperatorType::LOGICAL_WINDOW) {
                    const auto index = i - op.children[0]->types.size();
                    const auto &window = op.expressions.at(index)->Cast<d::BoundWindowExpression>();
                    nullable = !window_nonnull(window);
                }
                columns.push_back({allocate_id<p::ValueId>(next_value), "__physical_" + std::to_string(i),
                    types[i], nullable, boundary_role(op.types[i]), comparison(op.types[i])});
            }
        }
    }
    auto description = describe(op, parents, std::move(columns), draft);
    for (auto &input : description.inputs) input.domain = p::ConsumptionDomain::Complete;
    const auto ref = description.regions.front();
    const p::OutputRef result{description.id, 0};
    auto key = [&](const d::Expression &expression) {
        return value_ref(expression, *op.children[0], parents[0], draft);
    };
    auto orders = [&](const d::vector<d::BoundOrderByNode> &native) {
        p::SortKeys keys;
        for (const auto &item : native) {
            auto value = key(*item.expression);
            const auto &column = draft.plan().output(value.output).columns[value.ordinal];
            require(item.type == d::OrderType::ASCENDING || item.type == d::OrderType::DESCENDING, "unresolved extended order");
            require(item.null_order == d::OrderByNullType::NULLS_FIRST || item.null_order == d::OrderByNullType::NULLS_LAST, "unresolved extended NULL order");
            keys.push_back({value, item.type == d::OrderType::DESCENDING,
                item.null_order == d::OrderByNullType::NULLS_FIRST, column.comparison});
        }
        return keys;
    };
    // The first physical key identifies routing; all logical keys remain
    // in the native computation and the physical key list. Reordering this
    // metadata does not reorder output columns or DISTINCT ON selection.
    const auto select_routing_key=[&](p::PhysicalKey &keys,uint32_t ordinal) {
        const auto selected=std::find_if(keys.begin(),keys.end(),[&](const auto &value){
            return value.output==parents.front() && value.ordinal==ordinal;
        });
        require(selected!=keys.end(),"routing key is outside the complete logical key set");
        std::rotate(keys.begin(),selected,selected+1);
    };
    p::PhysicalNodePtr node;
    if (type == d::LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
        p::ValuesSpec spec{ref, parents.empty() ? p::SeedMode::Independent : p::SeedMode::PerSeedRow,
            op.Cast<d::LogicalExpressionGet>().expressions.size()};
        node = std::make_unique<p::ValuesNode>(description, std::move(spec));
    } else if (type == d::LogicalOperatorType::LOGICAL_GET) {
        auto &get = op.Cast<d::LogicalGet>();
        p::GeneratorSpec spec; spec.function = get.function.GetName().GetIdentifierName(); spec.parameters = ref;
        spec.seed = parents.empty() ? p::SeedMode::Independent : p::SeedMode::PerSeedRow;
        spec.partitioned_seed = !parents.empty() && (!get.ordinality_idx.IsValid() || !get.projected_input.empty());
        if (spec.partitioned_seed) description.inputs.front().domain = p::ConsumptionDomain::PerPartition;
        require(!description.outputs.front().columns.empty(), "generator output width");
        spec.result_type = description.outputs.front().columns.front().type;
        if (get.ordinality_idx.IsValid()) {
            const auto ordinal = get.ordinality_idx.GetIndex();
            if (ordinal < description.outputs.front().columns.size()) spec.ordinality = description.outputs.front().columns[ordinal].value;
        }
        node = std::make_unique<p::GeneratorNode>(description, std::move(spec));
    } else if (type == d::LogicalOperatorType::LOGICAL_DISTINCT) {
        auto &distinct = op.Cast<d::LogicalDistinct>();
        p::PhysicalKey keys;
        for (const auto &target : distinct.distinct_targets) keys.push_back(key(*target));
        if (distinct.distinct_type == d::DistinctType::DISTINCT_ON) {
            p::OrderedDistinctSpec spec; spec.keys = std::move(keys); spec.computation = ref;
            if (distinct.order_by) spec.selection_order = orders(distinct.order_by->orders);
            const auto requirement=native_distribution_requirements(op,buckets,false,false,false,true).front().children.front();
            if(requirement.kind==NativeDistributionKind::Hash && requirement.key_field) {
                if(requirement.key_fields.size()>1) {
                    const auto &columns=draft.plan().output(parents.front()).columns;
                    spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                    for(auto field:requirement.key_fields) {
                        spec.hash->key_types.push_back(columns.at(field).type);
                        spec.hash->comparisons.push_back(columns.at(field).comparison);
                    }
                } else {
                    select_routing_key(spec.keys,*requirement.key_field);
                    spec.hash=hash(draft.plan().output(parents.front()).columns.at(*requirement.key_field));
                }
                spec.buckets=buckets;description.inputs.front().domain=p::ConsumptionDomain::CoPartitioned;
            }
            node = std::make_unique<p::OrderedDistinctNode>(description, std::move(spec));
        } else {
            p::DistinctSpec spec{std::move(keys),ref};
            const auto requirement=native_distribution_requirements(op,buckets,false,false,false,true).front().children.front();
            if (requirement.kind==NativeDistributionKind::Hash && requirement.key_field) {
                if(requirement.key_fields.size()>1) {
                    const auto &columns=draft.plan().output(parents.front()).columns;
                    spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                    for(auto field:requirement.key_fields) {
                        spec.hash->key_types.push_back(columns.at(field).type);
                        spec.hash->comparisons.push_back(columns.at(field).comparison);
                    }
                } else {
                    select_routing_key(spec.keys,*requirement.key_field);
                    spec.hash=hash(draft.plan().output(parents.front()).columns.at(*requirement.key_field));
                }
                spec.buckets=buckets;description.inputs.front().domain=p::ConsumptionDomain::CoPartitioned;
            }
            node=std::make_unique<p::DistinctNode>(description,std::move(spec));
        }
    } else if (type == d::LogicalOperatorType::LOGICAL_UNION) {
        // No native set-operation region is evaluated: each branch is
        // materialized once into a newly numbered concatenated partition domain.
        description.regions.clear();
        draft.add_node(std::make_unique<p::UnionAllNode>(description, p::UnionAllSpec{}));
        return result;
    } else if (type == d::LogicalOperatorType::LOGICAL_EXCEPT || type == d::LogicalOperatorType::LOGICAL_INTERSECT) {
        auto &set = op.Cast<d::LogicalSetOperation>();
        p::SetSpec spec{type==d::LogicalOperatorType::LOGICAL_EXCEPT?p::SetMode::Except:p::SetMode::Intersect,set.setop_all,ref};
        const auto requirements=native_distribution_requirements(op,buckets,false,false,false,false,true).front().children;
        if (requirements.size()==2 && requirements[0].kind==NativeDistributionKind::Hash &&
            requirements[1].kind==NativeDistributionKind::Hash) {
            for(size_t side=0;side<2;++side) {
                require(requirements[side].key_field && requirements[side].key_field==requirements[0].key_field,
                    "Set routing key differs between branches");
                const auto fields=requirements[side].key_fields.empty()?std::vector<uint32_t>{*requirements[side].key_field}:requirements[side].key_fields;
                require(fields==(requirements[0].key_fields.empty()?std::vector<uint32_t>{*requirements[0].key_field}:requirements[0].key_fields),"Set routing tuples differ between branches");
                for(auto ordinal:fields) {
                    const auto &column=draft.plan().output(parents[side]).columns.at(ordinal);
                    spec.keys.push_back({parents[side],ordinal,column.value});
                }
                description.inputs[side].domain=p::ConsumptionDomain::CoPartitioned;
            }
            const auto width=spec.keys.size()/2;const auto &columns=draft.plan().output(parents.front()).columns;
            spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
            for(size_t i=0;i<width;++i) {
                spec.hash->key_types.push_back(columns.at(spec.keys[i].ordinal).type);
                spec.hash->comparisons.push_back(columns.at(spec.keys[i].ordinal).comparison);
            }
            spec.buckets=buckets;
        }
        node=std::make_unique<p::SetOperationNode>(description,std::move(spec));
    } else if (type == d::LogicalOperatorType::LOGICAL_WINDOW) {
        require(!op.expressions.empty(), "empty window region");
        auto &window = op.expressions.front()->Cast<d::BoundWindowExpression>();
        p::WindowSpec spec; spec.functions = ref;
        for (const auto &partition : window.Partitions()) spec.partition_keys.push_back(key(*partition));
        spec.order = orders(window.OrderBy());
        auto bound = [&](d::WindowBoundary boundary, p::FrameBound &out) {
            using B = d::WindowBoundary;
            switch (boundary) {
            case B::UNBOUNDED_PRECEDING: out.kind = p::FrameBoundary::UnboundedPreceding; break;
            case B::UNBOUNDED_FOLLOWING: out.kind = p::FrameBoundary::UnboundedFollowing; break;
            case B::CURRENT_ROW_ROWS: out.kind = p::FrameBoundary::CurrentRow; spec.mode = p::WindowFrameMode::Rows; break;
            case B::CURRENT_ROW_RANGE: out.kind = p::FrameBoundary::CurrentRow; spec.mode = p::WindowFrameMode::Range; break;
            case B::CURRENT_ROW_GROUPS: out.kind = p::FrameBoundary::CurrentRow; spec.mode = p::WindowFrameMode::Groups; break;
            default:
                out.kind = boundary == B::EXPR_PRECEDING_ROWS || boundary == B::EXPR_PRECEDING_RANGE || boundary == B::EXPR_PRECEDING_GROUPS ?
                    p::FrameBoundary::Preceding : p::FrameBoundary::Following;
                out.offset = ref;
                spec.mode = boundary == B::EXPR_PRECEDING_ROWS || boundary == B::EXPR_FOLLOWING_ROWS ? p::WindowFrameMode::Rows :
                    boundary == B::EXPR_PRECEDING_GROUPS || boundary == B::EXPR_FOLLOWING_GROUPS ? p::WindowFrameMode::Groups : p::WindowFrameMode::Range;
            }
        };
        bound(window.WindowStart(), spec.start); bound(window.WindowEnd(), spec.end);
        spec.exclusion = static_cast<p::FrameExclusion>(window.WindowExclude());
        for (const auto &expression : op.expressions) {
            const auto &other = expression->Cast<d::BoundWindowExpression>();
            require(same_window_spec(window, other), "Window region contains unsplit specifications");
        }
        const auto requirements=native_distribution_requirements(op,buckets,false,false,true).front().children.front();
        if (requirements.kind==NativeDistributionKind::Hash && requirements.key_field) {
            if(requirements.key_fields.size()>1) {
                const auto &columns=draft.plan().output(parents.front()).columns;
                spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                for(auto field:requirements.key_fields) {
                    spec.hash->key_types.push_back(columns.at(field).type);
                    spec.hash->comparisons.push_back(columns.at(field).comparison);
                }
            } else {
                select_routing_key(spec.partition_keys,*requirements.key_field);
                spec.hash=hash(draft.plan().output(parents.front()).columns.at(*requirements.key_field));
            }
            spec.buckets=buckets;
            description.inputs.front().domain=p::ConsumptionDomain::CoPartitioned;
        }
        const auto demand = evaluation.outputs.find(&op);
        if (spec.partition_keys.empty() && demand != evaluation.outputs.end() &&
            native_query_detail::finite_demand(demand->second))
            finite_global_windows.insert(description.id);
        node = std::make_unique<p::WindowNode>(description, std::move(spec));
    } else {
        const auto join_type = type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ?
            p::JoinType::Cross : physical_join_type(op.Cast<d::LogicalAnyJoin>().join_type);
        if (join_type == p::JoinType::Full) {
            if (op.HasSideEffects() || op.HasVolatileExpressions())
                unavailable("FULL JOIN has no safe distributed plan: volatile or side-effecting condition");
            return partitioned_full_join(op,parents,draft,path);
        }
        const bool cross = type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
        const bool allowed = cross || join_type==p::JoinType::Inner || join_type==p::JoinType::Left ||
            join_type==p::JoinType::Right || join_type==p::JoinType::LeftSemi || join_type==p::JoinType::LeftAnti;
        const bool stable = (!op.HasSideEffects() && !op.HasVolatileExpressions()) ||
            (separable_scalar_ancestors.count(&op) && native_subquery_graph(op) &&
             native_subquery_repeatable(*connection->context, op));
        if (!allowed || !stable)
            unavailable("JOIN has no safe distributed plan: unsupported or volatile join domain");
        node = build_nested_loop_join(std::move(description), join_type, ref, draft.plan());
    }
    cut_region(op, node->description(), path); freeze_computation(*node);
    draft.add_node(std::move(node)); return result;
}

p::NodeDescription NativePlanningSession::Impl::range_description(const std::vector<p::OutputRef> &parents, p::Columns columns,
        const p::DraftPhysicalPlan &draft, bool computation) {
    p::NodeDescription description;
    description.id = allocate_id<p::NodeId>(next_node);
    description.outputs = {output(std::move(columns))};
    if (computation) description.regions = {region_id()};
    description.logical.reason = "explicit ExistingNativeRangeV1 phase";
    for (size_t side = 0; side < parents.size(); ++side) {
        p::InputPort input; input.port = static_cast<uint32_t>(side); input.producer = parents[side];
        input.columns = draft.plan().output(parents[side]).columns;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i),static_cast<uint32_t>(i),input.columns[i].value});
        description.inputs.push_back(std::move(input));
    }
    return description;
}

void NativePlanningSession::Impl::remember_range(const p::NodeDescription &description, NativeLogicalPlan body,
        std::vector<NativeRegionInput> inputs, const d::vector<d::ColumnBinding> &logical_bindings) {
    NativeRegionInfo info{description.regions.front(),description.id,
        description.outputs,std::move(inputs),{}};
    native_physical::bind_region_inputs(info, description, *body.root);
    remember(std::move(info),std::move(body),logical_bindings);
}
} // namespace lemo
