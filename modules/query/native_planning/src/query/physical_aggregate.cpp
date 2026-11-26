#include "physical_builder.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <algorithm>

namespace lemo::native_physical {
namespace d = duckdb;
namespace p = physical;
bool state_aggregate_eligible(const d::LogicalAggregate &aggregate) {
    if (aggregate.expressions.empty() || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1)
        return false;
    if (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size())
        return false;
    for (const auto &expression : aggregate.expressions) {
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE) return false;
        const auto &call = expression->Cast<d::BoundAggregateExpression>();
        const auto &function = call.Function();
        const bool exported_state = call.StateExportMode() == d::AggregateStateExportMode::STATE_EXPORT;
        if (call.IsDistinct() || call.GetOrderBys() ||
            (call.StateExportMode() != d::AggregateStateExportMode::NONE && !exported_state) ||
            (exported_state && (aggregate.groups.empty() || !call.GetReturnType().IsAggregateState())) ||
            !function.HasGetStateTypeCallback() || !function.HasStateCombineCallback() ||
            function.HasExportAggregateStateCallback() != function.HasImportAggregateStateCallback()) return false;
        if (!function.GetStateType(call.BindInfo().get()).type.IsComplete()) return false;
        // Capability selection happens before constructing partial phases. Only
        // an unsupported column layout declines this optional optimization;
        // native binding errors still propagate.
        auto exported = d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(call.Copy());
        if (!exported_state) exported = d::ExportAggregateFunction::Bind(std::move(exported));
        try { (void)native_boundary_storage_type(exported->GetReturnType()); }
        catch (const UnsupportedTypeEncoding &) { return false; }
    }
    return true;
}
bool local_groups_eligible(const d::LogicalAggregate &aggregate) {
    if (!aggregate.expressions.empty() || aggregate.groups.empty() || !aggregate.grouping_functions.empty() ||
        aggregate.grouping_sets.size() > 1) return false;
    if (!aggregate.grouping_sets.empty()) {
        const auto &set = aggregate.grouping_sets.front();
        if (set.size() != aggregate.groups.size()) return false;
        for (size_t i = 0; i < aggregate.groups.size(); ++i)
            if (!set.count(d::ProjectionIndex(i))) return false;
    }
    for (const auto &group : aggregate.groups)
        if (!native_join_hash_type(group->GetReturnType(), true)) return false;
    return true;
}

// A closure family can contain both aggregate state and key-only deduplication
// phases. Use the distributed path when each aggregate has a supported phase.
bool state_aggregate_subtree_eligible(const d::LogicalOperator &op) {
    if (op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        const auto &aggregate = op.Cast<d::LogicalAggregate>();
        if (aggregate.expressions.empty()) {
            if (!local_groups_eligible(aggregate)) return false;
        } else if (!state_aggregate_eligible(aggregate)) {
            return false;
        }
    }
    for (const auto &child : op.children)
        if (!state_aggregate_subtree_eligible(*child)) return false;
    return true;
}

namespace {
class AggregateBuilder {
    AggregateBuildContext &ctx_;
public:
    explicit AggregateBuilder(AggregateBuildContext &context) : ctx_(context) {}
    p::NodeDescription state_description(p::OutputRef parent, p::Columns columns,
                                         p::ConsumptionDomain domain, const p::DraftPhysicalPlan &draft) {
        const auto &input_columns = draft.plan().output(parent).columns;
        p::InputPort input; input.port = 0; input.producer = parent; input.columns = input_columns; input.domain = domain;
        for (size_t i = 0; i < input_columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input_columns[i].value});
        return {ctx_.services.node_id(), {std::move(input)}, {ctx_.services.output(std::move(columns))},
            {ctx_.services.region_id()}, {{}, "explicit native aggregate state phase"}};
    }
    void remember_state(const p::NodeDescription &description, NativeLogicalPlan body, NativeRegionInput input,
                        const d::vector<d::ColumnBinding> &logical_bindings,
                        const std::vector<p::AggregateStateSignature> &states, p::PhysicalNodeKind phase) {
        NativeRegionInfo info{description.regions.front(), description.id,
            description.outputs, {input}, {}};
        info.state_signatures = states;
        info.aggregate_phase = phase;
        const auto &columns = description.inputs.front().columns;
        d::LogicalOperator *proxy = nullptr;
        std::function<void(d::LogicalOperator &)> find_proxy = [&](d::LogicalOperator &op) {
            if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() == 1 && sources.front().port == input.proxy.port) {
                    require(!proxy, "state region proxy occurs more than once"); proxy = &op;
                }
            }
            for (auto &child : op.children) find_proxy(*child);
        };
        find_proxy(*body.root);
        require(proxy, "state region has no declared proxy input");
        const auto bindings = proxy->GetColumnBindings();
        require(bindings.size() == columns.size(), "state region proxy input width differs");
        for (size_t i = 0; i < columns.size(); ++i)
            info.bindings.push_back({info.ref, {input.producer, static_cast<uint32_t>(i), columns[i].value},
                bindings[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
        ctx_.services.remember(std::move(info), std::move(body), logical_bindings);
    }
    d::unique_ptr<d::ParsedExpression> state_column(const std::string &name) {
        return d::make_uniq<d::ColumnRefExpression>(d::Identifier(name));
    }
    d::unique_ptr<d::ParsedExpression> state_function(const char *name,
            d::vector<d::unique_ptr<d::ParsedExpression>> arguments) {
        return d::make_uniq<d::FunctionExpression>(d::Identifier(name), std::move(arguments));
    }
    NativeLogicalPlan state_consumer(const NativeRegionInput &input, size_t groups,
            const d::vector<d::LogicalType> &state_types, const std::vector<bool> &retain_state) {
        auto query = d::make_uniq<d::SelectNode>();
        // TableFunction may bind its columns, so construct it before entering the
        // context transaction used by the explicit Binder below.
        query->from_table = ctx_.connection.TableFunction(native_source_function(input.proxy.port))->GetTableRef();
        for (size_t i = 0; i < groups; ++i) {
            query->select_list.push_back(state_column(input.proxy.names[i]));
            query->groups.group_expressions.push_back(state_column(input.proxy.names[i]));
        }
        for (size_t i = 0; i < state_types.size(); ++i) {
            require(input.proxy.types[groups + i].EqualsIncludingCollation(state_types[i]),
                "aggregate phase input state type differs");
            auto expression = state_column(input.proxy.names[groups + i]);
            {
                d::vector<d::unique_ptr<d::ParsedExpression>> combine;
                combine.push_back(std::move(expression));
                expression = state_function("combine_aggr", std::move(combine));
            }
            if(!retain_state[i]) {
                d::vector<d::unique_ptr<d::ParsedExpression>> consume;
                consume.push_back(std::move(expression));
                expression = state_function("finalize", std::move(consume));
            }
            query->select_list.push_back(std::move(expression));
        }
        NativeLogicalPlan result;
        ctx_.connection.context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*ctx_.connection.context);
            auto bound = binder->Bind(*query);
            result.root = std::move(bound.plan); result.root->ResolveOperatorTypes();
            result.types = result.root->types;
            result.names = std::move(bound.names);
            d::Planner::VerifyPlan(*ctx_.connection.context, result.root);
        });
        return result;
    }
p::OutputRef build_local_groups(d::LogicalAggregate &aggregate, p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data = {}, bool partial_only = false) {
    // The final node compares the original full key tuple. The map node
    // merely removes duplicates within each original input partition.
    auto child_path=path;child_path.push_back(0);
    const auto parent=existing_data ? *existing_data : ctx_.services.build(*aggregate.children.front(),draft,std::move(child_path));
    auto input=ctx_.input(parent,draft);
    auto query=ctx_.connection.TableFunction(native_source_function(input.proxy.port))->GetQueryNode();
    NativeLogicalPlan local;
    ctx_.connection.context->RunFunctionInTransaction([&] {
        auto binder=d::Binder::CreateBinder(*ctx_.connection.context);
        auto seed=binder->Bind(*query);seed.plan->ResolveOperatorTypes();
        auto node=aggregate.Copy(*ctx_.connection.context);
        const auto before=node->children.front()->GetColumnBindings(),after=seed.plan->GetColumnBindings();
        d::BindingReplacementGraph replacements;
        for(size_t i=0;i<before.size();++i)replacements.Add(before[i],after[i]);
        node->children.front()=std::move(seed.plan);
        d::ColumnBindingRewrite::ApplyToChild(node,0,before,replacements);
        node->ResolveOperatorTypes();local.root=std::move(node);local.types=local.root->types;
        for(size_t i=0;i<local.types.size();++i)local.names.emplace_back("__group_"+std::to_string(i));
        d::Planner::VerifyPlan(*ctx_.connection.context,local.root);
    });
    p::AggregateSpec spec;spec.buckets=ctx_.buckets;p::Columns columns;
    for(const auto &group:aggregate.groups) {
        const auto key=ctx_.services.value_ref(*group,*aggregate.children.front(),parent,draft);
        spec.groups.push_back(key);columns.push_back(draft.plan().output(parent).columns.at(key.ordinal));
    }
    auto description=state_description(parent,columns,p::ConsumptionDomain::PerPartition,draft);
    spec.computation=description.regions.front();const p::OutputRef partial_ref{description.id,0};
    const auto bindings=local.root->GetColumnBindings();
    d::unique_ptr<d::LogicalOperator> local_child,final;
    ctx_.connection.context->RunFunctionInTransaction([&] {
        if (!partial_only) {
            local_child=local.root->Copy(*ctx_.connection.context);
            final=aggregate.Copy(*ctx_.connection.context);
        }
    });
    remember_state(description,std::move(local),std::move(input),bindings,{},p::PhysicalNodeKind::PartialAggregate);
    auto node=std::make_unique<p::PartialAggregateNode>(description,spec);
    ctx_.services.freeze(*node);draft.add_node(std::move(node));
    if (partial_only) return partial_ref;
    // Rebind only the final grouping expressions to the map output; preserve
    // the original output binding domain and its public consumers.
    final->children.front()=std::move(local_child);
    auto &final_aggregate=final->Cast<d::LogicalAggregate>();
    for(size_t i=0;i<final_aggregate.groups.size();++i)
        final_aggregate.groups[i]=d::make_uniq<d::BoundColumnRefExpression>(aggregate.groups[i]->GetReturnType(),bindings[i]);
    final->ResolveOperatorTypes();
    return ctx_.services.relational(*final,{partial_ref},draft,path);
}
    p::OutputRef build_state_phases(d::LogicalAggregate &aggregate, p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data, bool preserve_state) {
        const bool exported_input = std::any_of(aggregate.expressions.begin(), aggregate.expressions.end(), [](const auto &expression) {
            return expression->GetReturnType().IsAggregateState();
        });
        StartupTrace timing("master", exported_input ? "native.aggregate_split_exported_state" : "native.aggregate_split");
        require(aggregate.children.size() == 1, "state aggregate input arity");
        const auto final_types = aggregate.types; // No implicit HUGEINT-to-DECIMAL narrowing.
        const size_t groups = aggregate.groups.size();
        auto child_path = path; child_path.push_back(0);
        const auto parent = existing_data ? *existing_data : ctx_.services.build(*aggregate.children.front(), draft, std::move(child_path));

        auto partial_input = ctx_.input(parent, draft);
        auto proxy_query = ctx_.connection.TableFunction(native_source_function(partial_input.proxy.port))->GetQueryNode();
        NativeLogicalPlan partial;
        d::vector<d::LogicalType> state_types;
        ctx_.connection.context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*ctx_.connection.context);
            d::LogicalPlanStatement statement(aggregate.Copy(*ctx_.connection.context));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
            auto local = std::move(bound.plan); local->ResolveOperatorTypes();
            const auto before = local->children.front()->GetColumnBindings();
            auto child_binder = d::Binder::CreateBinder(*ctx_.connection.context, binder.get());
            auto seed = child_binder->Bind(*proxy_query); seed.plan->ResolveOperatorTypes();
            const auto after = seed.plan->GetColumnBindings();
            require(before.size() == after.size(), "state aggregate input binding width");
            d::BindingReplacementGraph replacements;
            for (size_t i = 0; i < before.size(); ++i) {
                bool repeated = false;
                for (size_t j = 0; j < i; ++j) repeated |= before[j] == before[i];
                if (!repeated) replacements.Add(before[i], after[i]);
            }
            local->children.front() = std::move(seed.plan);
            d::ColumnBindingRewrite::ApplyToChild(local, 0, before, replacements);
            for (auto &expression : local->expressions) {
                auto call = d::unique_ptr_cast<d::Expression,d::BoundAggregateExpression>(std::move(expression));
                if (call->StateExportMode() == d::AggregateStateExportMode::STATE_EXPORT)
                    expression = std::move(call);
                else
                    expression = d::ExportAggregateFunction::Bind(std::move(call));
                state_types.push_back(expression->GetReturnType());
            }
            local->ResolveOperatorTypes();
            // Aggregate phases exchange native state values inside a Task. The
            // Shuffle boundary owns native column storage.
            partial.root = std::move(local); partial.types = partial.root->types;
            for (size_t i = 0; i < partial.types.size(); ++i) partial.names.emplace_back("__physical_state_" + std::to_string(i));
            d::Planner::VerifyPlan(*ctx_.connection.context, partial.root);
        });
        p::Columns state_columns;
        p::AggregateSpec partial_spec; partial_spec.buckets = ctx_.buckets;
        for (size_t i = 0; i < groups; ++i) {
            auto key = ctx_.services.value_ref(*aggregate.groups[i], *aggregate.children.front(), parent, draft);
            partial_spec.groups.push_back(key);
            state_columns.push_back(draft.plan().output(parent).columns[key.ordinal]);
        }
        for (size_t i = 0; i < state_types.size(); ++i) {
            p::PhysicalColumn column{ctx_.services.value_id(), "__state_" + std::to_string(i),
                native_boundary_storage_type(state_types[i]),
                true, p::ValueRole::AggregateState, comparison(state_types[i])};
            state_columns.push_back(column);
            const auto &call = aggregate.expressions[i]->Cast<d::BoundAggregateExpression>();
            d::vector<d::LogicalType> arguments;
            for (const auto &argument : call.GetChildren()) arguments.push_back(argument->GetReturnType());
            partial_spec.states.push_back({"v2.0.0",call.Function().GetName().GetIdentifierName() + ":" + state_types[i].ToString(),
                std::string("CSPARK_NATIVE_IO_1:") + native_fragment_build_id, std::vector<d::LogicalType>(arguments.begin(), arguments.end()), {column}});
        }
        auto partial_description = state_description(parent,state_columns,p::ConsumptionDomain::PerPartition,draft);
        partial_spec.computation = partial_description.regions.front();
        const p::OutputRef partial_ref{partial_description.id,0};
        const auto partial_bindings = partial.root->GetColumnBindings();
        remember_state(partial_description,std::move(partial),std::move(partial_input),partial_bindings, partial_spec.states, p::PhysicalNodeKind::PartialAggregate);
        auto partial_node = std::make_unique<p::PartialAggregateNode>(partial_description,partial_spec);
        ctx_.services.freeze(*partial_node); draft.add_node(std::move(partial_node));
        // The complete group domain is either finalized or retained as a
        // native MergeAggregate state for a subsequent associative scan.
        auto final_input = ctx_.input(partial_ref,draft);
        std::vector<bool> retain_state;
        auto expected_types = aggregate.types;
        for (size_t i = 0; i < state_types.size(); ++i) {
            retain_state.push_back(preserve_state || final_types[groups + i].IsAggregateState());
            if (preserve_state) expected_types[groups + i] = state_types[i];
        }
        const bool merges_state = std::any_of(retain_state.begin(), retain_state.end(), [](bool retained) { return retained; });
        auto final = state_consumer(final_input, groups, state_types, retain_state);
        require(final.root->types==expected_types,"aggregate consumer changed its exact native result types");
        p::Columns final_columns;
        for (size_t i = 0; i < groups; ++i) final_columns.push_back(state_columns[i]);
        for (size_t i = groups; i < final_types.size(); ++i) {
            if(retain_state[i-groups]) {
                auto column=state_columns[i];column.value=ctx_.services.value_id();
                final_columns.push_back(column);continue;
            }
            const auto name = aggregate.expressions[i-groups]->Cast<d::BoundAggregateExpression>()
                .Function().GetName().GetIdentifierName();
            final_columns.push_back({ctx_.services.value_id(),"__aggregate_" + std::to_string(i-groups),
                native_boundary_storage_type(final_types[i]),
                name != "count" && name != "count_star", boundary_role(final_types[i]), comparison(aggregate.types[i])});
        }
        auto final_description = state_description(partial_ref,std::move(final_columns),
            groups ? p::ConsumptionDomain::CoPartitioned : p::ConsumptionDomain::Complete,draft);
        auto final_spec = partial_spec; final_spec.groups.clear(); final_spec.computation = final_description.regions.front();
        for (size_t i = 0; i < groups; ++i)
            final_spec.groups.push_back({partial_ref,static_cast<uint32_t>(i),state_columns[i].value});
        if (groups) {
            p::HashContract contract{"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {}, {}};
            for (size_t i = 0; i < groups; ++i) {
                contract.key_types.push_back(state_columns[i].type);
                contract.comparisons.push_back(state_columns[i].comparison);
            }
            final_spec.hash = std::move(contract);
        }
        const auto result_bindings=preserve_state?final.root->GetColumnBindings():aggregate.GetColumnBindings();
        if (merges_state) {
            final_spec.states.clear();
            for (size_t i = 0; i < retain_state.size(); ++i) {
                if (!retain_state[i]) continue;
                auto signature = partial_spec.states[i];
                signature.state_columns = {final_description.outputs.front().columns[groups + i]};
                final_spec.states.push_back(std::move(signature));
            }
        }
        remember_state(final_description,std::move(final),std::move(final_input),result_bindings, final_spec.states,
            merges_state?p::PhysicalNodeKind::MergeAggregate:p::PhysicalNodeKind::FinalAggregate);
        const p::OutputRef result{final_description.id,0};
        if(merges_state) {
            auto node=std::make_unique<p::MergeAggregateNode>(final_description,std::move(final_spec));
            ctx_.services.freeze(*node);draft.add_node(std::move(node));return result;
        }
        auto final_node = std::make_unique<p::FinalAggregateNode>(final_description,std::move(final_spec));
        ctx_.services.freeze(*final_node); draft.add_node(std::move(final_node));
        return result;
    }
};
}
p::OutputRef build_local_group_candidates(AggregateBuildContext &ctx,
        d::LogicalAggregate &aggregate, p::OutputRef parent, p::DraftPhysicalPlan &draft,
        const std::vector<uint32_t> &path) {
    return AggregateBuilder(ctx).build_local_groups(aggregate, draft, path, parent, true);
}
p::OutputRef build_local_group_phases(AggregateBuildContext &ctx, d::LogicalAggregate &aggregate,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
    return AggregateBuilder(ctx).build_local_groups(aggregate, draft, path);
}
std::optional<p::OutputRef> build_state_aggregate(AggregateBuildContext &ctx, d::LogicalOperator &op,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data, bool preserve_state) {
    if (op.type != d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) return {};
    auto &aggregate = op.Cast<d::LogicalAggregate>();
    AggregateBuilder builder(ctx);
    if (aggregate.expressions.empty()) {
        if (!local_groups_eligible(aggregate)) return {};
        return builder.build_local_groups(aggregate, draft, path, existing_data);
    }
    if (!state_aggregate_eligible(aggregate)) return {};
    return builder.build_state_phases(aggregate, draft, path, existing_data, preserve_state);
}
p::OutputRef build_aggregate_state_phases(AggregateBuildContext &ctx, d::LogicalAggregate &aggregate,
        p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data) {
    return AggregateBuilder(ctx).build_state_phases(aggregate, draft, path, existing_data, false);
}
}
