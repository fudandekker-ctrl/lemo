#include <duckdb/main/connection.hpp>
#include "physical_window.hpp"
#include "lemo/native_planning/detail/window_limit.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/function/window_function.hpp>
#include <algorithm>
namespace lemo::native_physical {
namespace d = duckdb;
namespace p = physical;
void collect_window_limits(d::LogicalOperator &op,
    std::vector<p::WindowGroupLimitCandidate> &candidates,
    std::map<const d::LogicalOperator *, uint64_t> &identities,
    std::map<uint64_t, const d::LogicalOperator *> &windows, WindowSpecComparison same_window_spec) {
    for(auto &child:op.children)collect_window_limits(*child,candidates,identities,windows,same_window_spec);
    if(op.type!=d::LogicalOperatorType::LOGICAL_FILTER || op.children.size()!=1)return;
    for(const auto &e:op.expressions)if(e->CanThrow() || e->IsVolatile() || !e->IsConsistent())return;
    std::function<void(const d::Expression &)> predicate=[&](const d::Expression &expression) {
        if(expression.GetExpressionType()==d::ExpressionType::CONJUNCTION_AND) {
            for(const auto &child:expression.Cast<d::BoundFunctionExpression>().GetChildren())predicate(*child);
            return;
        }
        auto bound=native_window_limit::upper_bound(expression);if(!bound)return;
        auto *node=op.children.front().get();d::vector<d::ColumnBinding> wanted{bound->binding};
        if(!native_window_limit::projections(node,wanted) || node->type!=d::LogicalOperatorType::LOGICAL_WINDOW || node->children.size()!=1)return;
        const auto &first=node->expressions.front()->Cast<d::BoundWindowExpression>();
        for(const auto &e:node->expressions) {
            if(e->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW || !native_window_limit::ranking(e->Cast<d::BoundWindowExpression>()) ||
                (!same_window_spec(first,e->Cast<d::BoundWindowExpression>()) ||
                 !native_window_limit::same_keys(first,e->Cast<d::BoundWindowExpression>())))return;
        }
        // No private transport adapters in candidate-only fragments yet.
        for(const auto &type:node->children[0]->types)if(native_value_codec_type(type))return;
        const auto bindings=node->GetColumnBindings();const auto width=node->children[0]->types.size();
        const auto found=std::find(bindings.begin()+width,bindings.end(),wanted[0]);if(found==bindings.end())return;
        const auto ordinal=static_cast<uint32_t>(found-bindings.begin()-width);
        auto identity=identities.find(node);
        if(identity==identities.end()) {
            const auto id=static_cast<uint64_t>(identities.size()+1);
            identity=identities.emplace(node,id).first; windows.emplace(id,node);
        }
        candidates.push_back({identity->second,ordinal,bound->limit});
    };
    for(const auto &e:op.expressions)predicate(*e);
}
WindowLimitSelections select_window_limits(d::LogicalOperator &op, const p::WindowGroupLimitSelector &selector,
                                          WindowSpecComparison same_window_spec) {
    WindowLimitSelections window_limits;
    if(!selector)return window_limits;
    std::vector<p::WindowGroupLimitCandidate> candidates;
    std::map<const d::LogicalOperator *, uint64_t> identities;
    std::map<uint64_t, const d::LogicalOperator *> windows;
    collect_window_limits(op,candidates,identities,windows,same_window_spec);
    const auto selected=selector(candidates);
    p::validate_window_group_limit_selection(candidates,selected);
    for(const auto &choice:selected)
        window_limits.emplace(windows.at(choice.window),WindowLimitCandidate{choice.function,choice.limit});
    return window_limits;
}
p::OutputRef build_window_candidates(WindowBuildContext &ctx, d::LogicalOperator &op,p::OutputRef parent,p::DraftPhysicalPlan &draft,
                               const std::vector<uint32_t> &path,const WindowLimitCandidate &candidate) {
    auto columns=draft.plan().output(parent).columns;
    for(size_t i=columns.size();i<op.types.size();++i)
        columns.push_back({ctx.value_id(),"__candidate_rank_"+std::to_string(i),
            op.types[i],false,p::ValueRole::Business,comparison(op.types[i])});
    auto description=ctx.describe(op,{parent},std::move(columns),draft);
    ctx.cut(op,description,path);
    const auto ref=description.regions.front();
    const auto retained=draft.plan().output(parent).columns;
    ctx.edit_unfrozen_region(ref, [&](NativeRegionInfo &info, NativeLogicalPlan &body) {
        ctx.connection.context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*ctx.connection.context);
            d::LogicalPlanStatement statement(std::move(body.root));
            auto rebound=binder->Bind(static_cast<d::SQLStatement &>(statement));
            auto root=std::move(rebound.plan);root->ResolveOperatorTypes();
            const auto bindings=root->GetColumnBindings();
            auto predicate=d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,
                d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,bindings.at(retained.size()+candidate.function)),
                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(candidate.limit)));
            auto filter=d::make_uniq<d::LogicalFilter>(std::move(predicate));filter->children.push_back(std::move(root));
            d::vector<d::unique_ptr<d::Expression>> expressions;
            for(size_t i=0;i<retained.size();++i)expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(op.children[0]->types[i],bindings[i]));
            auto projection=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
            projection->children.push_back(std::move(filter));projection->ResolveOperatorTypes();
            body=native_plan(std::move(projection),retained);
            const auto outputs=body.root->GetColumnBindings();
            info.bindings.erase(std::remove_if(info.bindings.begin(),info.bindings.end(),[&](const NativeValueBinding &b) {
                return b.direction==NativeBindingDirection::Output && b.ordinal>=retained.size();
            }),info.bindings.end());
            for(auto &b:info.bindings)if(b.direction==NativeBindingDirection::Output)b.binding=outputs.at(b.ordinal);
        });
        description.outputs.front().columns=retained;info.outputs=description.outputs;
        info.source_leaf_inputs=true;
    });
    p::WindowGroupLimitSpec spec;spec.computation=ref;spec.limit=candidate.limit;spec.function_ordinal=candidate.function;
    const auto &window=op.expressions.at(candidate.function)->Cast<d::BoundWindowExpression>();
    spec.function=window.WindowFunction()->GetName().GetIdentifierName();
    for(const auto &key:window.Partitions())spec.partition_keys.push_back(ctx.value_ref(*key,*op.children[0],parent,draft));
    for(const auto &order:window.OrderBy())spec.order.push_back({ctx.value_ref(*order.expression,*op.children[0],parent,draft),
        order.type==d::OrderType::DESCENDING,order.null_order==d::OrderByNullType::NULLS_FIRST,comparison(order.expression->GetReturnType())});
    auto node=std::make_unique<p::WindowGroupLimitNode>(description,std::move(spec));
    ctx.freeze(*node);draft.add_node(std::move(node));return {description.id,0};
}

}
