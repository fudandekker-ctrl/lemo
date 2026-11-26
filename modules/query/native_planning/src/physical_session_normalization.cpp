#include "physical_session_internal.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/distribution.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

bool NativePlanningSession::Impl::same_window_spec(const d::BoundWindowExpression &left, const d::BoundWindowExpression &right) {
    return left.PartitionsAreEquivalent(right) && left.OrderBy().size() == right.OrderBy().size() &&
        left.GetSharedOrders(right) == left.OrderBy().size() &&
        left.WindowStart() == right.WindowStart() && left.WindowEnd() == right.WindowEnd() &&
        left.WindowExclude() == right.WindowExclude() &&
        d::Expression::Equals(left.StartExpr(), right.StartExpr()) &&
        d::Expression::Equals(left.EndExpr(), right.EndExpr());
}

bool NativePlanningSession::Impl::dynamic_ntile(const d::BoundWindowExpression &window) {
    if (!window.WindowFunction() || window.WindowFunction()->window_enum != d::ExpressionType::WINDOW_NTILE ||
        window.GetChildren().size() != 1) return false;
    const auto &arg = *window.GetChildren()[0];
    if (arg.GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT || arg.GetReturnType() != d::LogicalType::BIGINT) return true;
    const auto &value = arg.Cast<d::BoundConstantExpression>().GetValue();
    return value.IsNull() || value.GetValue<int64_t>() <= 0;
}

unsigned NativePlanningSession::Impl::window_execution_family(const d::BoundWindowExpression &w,bool complete) {
    const auto safe=[](const d::Expression &e){return !e.CanThrow() && !e.IsVolatile() && e.IsConsistent();};
    for(const auto &arg:w.GetChildren())if(!safe(*arg))return 0;
    for(const auto &key:w.OrderBy())if(!safe(*key.expression))return 0;
    const bool ignores_frame=w.WindowFunction() &&
        w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_FIRST_VALUE &&
        w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_LAST_VALUE &&
        w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_NTH_VALUE;
    const auto boundary_safe=[&](const d::Expression &e){return ((complete && !ignores_frame) || !e.CanThrow()) && !e.IsVolatile() && e.IsConsistent();};
    if((w.StartExpr() && !boundary_safe(*w.StartExpr())) || (w.EndExpr() && !boundary_safe(*w.EndExpr())) ||
        (w.Filter() && !safe(*w.Filter())) || w.IgnoreNulls() || !w.ArgOrders().empty())return 0;
    if(w.AggregateFunction())return 1;
    if(!w.WindowFunction())return 0;
    using E=d::ExpressionType;
    switch(w.WindowFunction()->window_enum) {
    case E::WINDOW_ROW_NUMBER:case E::WINDOW_RANK:case E::WINDOW_RANK_DENSE:
    case E::WINDOW_PERCENT_RANK:case E::WINDOW_CUME_DIST:return 2;
    case E::WINDOW_NTILE:return dynamic_ntile(w)?5:2;
    case E::WINDOW_LEAD:case E::WINDOW_LAG:return 3;
    case E::WINDOW_FIRST_VALUE:case E::WINDOW_LAST_VALUE:case E::WINDOW_NTH_VALUE:return 4;
    default:return 0;
    }
}

bool NativePlanningSession::Impl::same_window_execution_group(const d::BoundWindowExpression &left, const d::BoundWindowExpression &right,bool families,bool complete) {
    return same_window_spec(left,right) && dynamic_ntile(left) == dynamic_ntile(right) &&
        (!families || window_execution_family(left,complete)==window_execution_family(right,complete));
}

bool NativePlanningSession::Impl::shared_bounded_window_strategy(d::LogicalOperator &op) {
    using B=d::WindowBoundary;using E=d::ExpressionType;
    for(const auto &expression:op.expressions) {
        const auto &w=expression->Cast<d::BoundWindowExpression>();
        if(w.WindowStart()==B::UNBOUNDED_PRECEDING || w.WindowEnd()==B::UNBOUNDED_FOLLOWING)return false;
        if(!w.WindowFunction())continue;
        const auto kind=w.WindowFunction()->window_enum;
        if(kind!=E::WINDOW_FIRST_VALUE && kind!=E::WINDOW_LAST_VALUE && kind!=E::WINDOW_NTH_VALUE &&
            kind!=E::WINDOW_LEAD && kind!=E::WINDOW_LAG)return false;
        const bool range=w.WindowStart()==B::EXPR_PRECEDING_RANGE || w.WindowStart()==B::EXPR_FOLLOWING_RANGE ||
            w.WindowEnd()==B::EXPR_PRECEDING_RANGE || w.WindowEnd()==B::EXPR_FOLLOWING_RANGE;
        if(range && (kind==E::WINDOW_LEAD || kind==E::WINDOW_LAG))return false;
    }
    return true;
}

bool NativePlanningSession::Impl::complete_window_output(const d::LogicalOperator &op) const {
    const auto found=evaluation.outputs.find(&op);
    return found!=evaluation.outputs.end() && found->second.kind==native_query_detail::DemandKind::Complete &&
        !found->second.finite_origin && !found->second.may_skip;
}

bool NativePlanningSession::Impl::needs_window_split(d::LogicalOperator &op) {
    if (op.type == d::LogicalOperatorType::LOGICAL_WINDOW && op.expressions.size() > 1) {
        const auto &first = op.expressions.front()->Cast<d::BoundWindowExpression>();
        const bool complete=complete_window_output(op);
        const bool families=!shared_bounded_window_strategy(op) && std::all_of(op.expressions.begin(),op.expressions.end(),[&](const auto &e){return window_execution_family(e->template Cast<d::BoundWindowExpression>(),complete)!=0;});
        for (const auto &expression : op.expressions)
            if (!same_window_execution_group(first, expression->Cast<d::BoundWindowExpression>(),families,complete)) return true;
    }
    for (auto &child : op.children) if (needs_window_split(*child)) return true;
    return false;
}

d::BindingReplacementGraph NativePlanningSession::Impl::split_windows(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
    const auto before = op->GetColumnBindings();
    for (size_t side = 0; side < op->children.size(); ++side) {
        const auto child_before = op->children[side]->GetColumnBindings();
        const auto replacements = split_windows(op->children[side], binder);
        if (!replacements.Empty()) d::ColumnBindingRewrite::ApplyToChild(op, side, child_before, replacements);
    }
    if (op->type == d::LogicalOperatorType::LOGICAL_WINDOW && op->expressions.size() > 1) {
        std::vector<std::vector<size_t>> groups;
        const bool complete=complete_window_output(*op);
        const bool families=!shared_bounded_window_strategy(*op) && std::all_of(op->expressions.begin(),op->expressions.end(),[&](const auto &e){return window_execution_family(e->template Cast<d::BoundWindowExpression>(),complete)!=0;});
        for (size_t i = 0; i < op->expressions.size(); ++i) {
            const auto &window = op->expressions[i]->Cast<d::BoundWindowExpression>();
            auto group = std::find_if(groups.begin(), groups.end(), [&](const auto &indices) {
                return same_window_execution_group(window, op->expressions[indices.front()]->template Cast<d::BoundWindowExpression>(),families,complete);
            });
            if (group == groups.end()) groups.push_back({i}); else group->push_back(i);
        }
        if (groups.size() > 1) {
            require(op->children.size() == 1, "Window split requires one input");
            const auto inputs = op->children.front()->GetColumnBindings();
            const auto input_types = op->children.front()->types;
            auto expressions = std::move(op->expressions);
            std::vector<d::ColumnBinding> results(expressions.size());
            d::vector<d::LogicalType> result_types;
            for (const auto &expression : expressions) result_types.push_back(expression->GetReturnType());
            auto chain = std::move(op->children.front());
            for (const auto &indices : groups) {
                auto window = d::make_uniq<d::LogicalWindow>(binder.GenerateTableIndex());
                for (auto index : indices) {
                    results[index] = {window->window_index, d::ProjectionIndex(window->expressions.size())};
                    window->expressions.push_back(std::move(expressions[index]));
                }
                window->children.push_back(std::move(chain));
                window->ResolveOperatorTypes(); chain = std::move(window);
            }
            d::vector<d::unique_ptr<d::Expression>> projection;
            for (size_t i = 0; i < inputs.size(); ++i)
                projection.push_back(d::make_uniq<d::BoundColumnRefExpression>(input_types[i], inputs[i]));
            for (size_t i = 0; i < results.size(); ++i)
                projection.push_back(d::make_uniq<d::BoundColumnRefExpression>(result_types[i], results[i]));
            auto restore = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(projection));
            restore->children.push_back(std::move(chain)); restore->ResolveOperatorTypes();
            op = std::move(restore);
        }
    }
    const auto after = op->GetColumnBindings();
    require(before.size() == after.size(), "Window split changes output width");
    d::BindingReplacementGraph replacements;
    for (size_t i = 0; i < before.size(); ++i) {
        if (before[i] == after[i] || std::find(before.begin(), before.begin() + i, before[i]) != before.begin() + i) continue;
        replacements.Add(before[i], after[i]);
    }
    return replacements;
}

void NativePlanningSession::Impl::normalize_terminal_order(d::unique_ptr<d::LogicalOperator> &op) {
    if (op->type != d::LogicalOperatorType::LOGICAL_PROJECTION || op->children.size()!=1) return;
    normalize_terminal_order(op->children[0]);
    if (op->children[0]->type!=d::LogicalOperatorType::LOGICAL_ORDER_BY) return;
    for (const auto &expression:op->expressions)
        if (expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
            expression->Cast<d::BoundColumnRefExpression>().Depth()) return;
    auto &order=op->children[0]->Cast<d::LogicalOrder>();
    const auto bindings=op->GetColumnBindings();
    d::ColumnBindingReplacer replace;
    for (const auto &item:order.orders) {
        if (item.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF) return;
        const auto key=item.expression->Cast<d::BoundColumnRefExpression>().Binding();
        size_t slot=0;
        for (;slot<op->expressions.size();++slot)
            if (op->expressions[slot]->Cast<d::BoundColumnRefExpression>().Binding()==key) break;
        if(slot==op->expressions.size()) return;
        replace.replacement_bindings.emplace_back(key,bindings[slot]);
    }
    auto projection=std::move(op);
    auto sorted=std::move(projection->children[0]);
    projection->children[0]=std::move(sorted->children[0]);
    projection->ResolveOperatorTypes();
    replace.VisitOperatorBindings(*sorted);
    sorted->Cast<d::LogicalOrder>().projection_map.clear();
    sorted->children[0]=std::move(projection);
    sorted->ResolveOperatorTypes();op=std::move(sorted);
    require(op->GetColumnBindings()==bindings,"terminal Order normalization changed result bindings");
}

void NativePlanningSession::Impl::defer_topn_payload(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
    for (auto &child : op->children) defer_topn_payload(child, binder);
    d::LogicalOperator *ordered = op.get();
    if (op->type == d::LogicalOperatorType::LOGICAL_LIMIT) {
        const auto &limit = op->Cast<d::LogicalLimit>();
        if (limit.limit_val.Type() != d::LimitNodeType::CONSTANT_VALUE ||
            (limit.offset_val.Type() != d::LimitNodeType::CONSTANT_VALUE &&
             limit.offset_val.Type() != d::LimitNodeType::UNSET)) return;
        // The same placement remains necessary with the optional kernel
        // TopN rewrite disabled. Follow DuckDB LimitPushdown's row-local
        // transpose, conservatively retaining every volatile projection.
        if (op->children[0]->type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
            auto &project = *op->children[0];
            bool safe = true;
            for (auto &expression : project.expressions)
                d::ExpressionIterator::EnumerateExpression(expression, [&](d::Expression &value) {
                    if (value.IsVolatile() || value.GetExpressionClass() == d::ExpressionClass::BOUND_SUBQUERY ||
                        (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                         value.Cast<d::BoundColumnRefExpression>().Depth())) safe = false;
                });
            if (!safe) return;
            auto outer = std::move(op->children[0]);
            op->children[0] = std::move(outer->children[0]);
            defer_topn_payload(op, binder);
            outer->children[0] = std::move(op);
            outer->ResolveOperatorTypes();
            op = std::move(outer);
            return;
        }
        ordered = op->children[0].get();
        if (ordered->type != d::LogicalOperatorType::LOGICAL_ORDER_BY ||
            !ordered->Cast<d::LogicalOrder>().projection_map.empty()) return;
    } else if (op->type != d::LogicalOperatorType::LOGICAL_TOP_N) return;
    if (ordered->children.size() != 1 ||
        ordered->children[0]->type != d::LogicalOperatorType::LOGICAL_PROJECTION) return;
    auto &projection = ordered->children[0]->Cast<d::LogicalProjection>();
    if (projection.children.size() != 1) return;
    const auto outputs = projection.GetColumnBindings();
    std::set<size_t> early;
    bool valid = true, deferred = false;
    auto &orders = ordered->type == d::LogicalOperatorType::LOGICAL_TOP_N ?
        ordered->Cast<d::LogicalTopN>().orders : ordered->Cast<d::LogicalOrder>().orders;
    for (auto &order : orders)
        d::ExpressionIterator::EnumerateExpression(order.expression, [&](d::Expression &expression) {
            if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return;
            const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
            const auto found = std::find(outputs.begin(), outputs.end(), ref.Binding());
            if (ref.Depth() || found == outputs.end()) valid = false;
            else early.insert(found - outputs.begin());
        });
    for (size_t i = 0; i < projection.expressions.size(); ++i) {
        const auto &expression = *projection.expressions[i];
        // Preserve pinned DuckDB's volatile evaluation/offset semantics.
        if (expression.IsVolatile()) early.insert(i);
        deferred |= !early.count(i) && expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF;
        d::ExpressionIterator::EnumerateExpression(projection.expressions[i], [&](const d::Expression &value) {
            if (value.GetExpressionClass() == d::ExpressionClass::BOUND_SUBQUERY ||
                (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                    value.Cast<d::BoundColumnRefExpression>().Depth())) valid = false;
        });
    }
    if (!valid) return;
    const bool direct_keys = std::all_of(early.begin(), early.end(), [&](size_t i) {
        return projection.expressions[i]->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF;
    });
    if (direct_keys) {
        // Bubble through alias/projection chains without creating another
        // carrier layer that would hide deferred expressions below it.
        d::ColumnBindingReplacer keys;
        for (const auto i : early)
            keys.replacement_bindings.emplace_back(outputs[i],
                projection.expressions[i]->Cast<d::BoundColumnRefExpression>().Binding());
        auto outer = std::move(ordered->children[0]);
        ordered->children[0] = std::move(outer->children[0]);
        keys.VisitOperatorBindings(*ordered);
        op->ResolveOperatorTypes();
        defer_topn_payload(op, binder);
        outer->children[0] = std::move(op);
        outer->ResolveOperatorTypes();
        op = std::move(outer);
        return;
    }
    if (!deferred) return;
    auto outer = std::move(ordered->children[0]);
    auto input = std::move(outer->children[0]);
    input->ResolveOperatorTypes();
    const auto bindings = input->GetColumnBindings();
    const auto table = binder.GenerateTableIndex();
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for (size_t i = 0; i < bindings.size(); ++i)
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[i], bindings[i]));
    d::ColumnBindingReplacer keys, payload;
    for (size_t i = 0; i < bindings.size(); ++i)
        payload.replacement_bindings.emplace_back(bindings[i], d::ColumnBinding(table, d::ProjectionIndex(i)));
    for (const auto i : early) {
        const auto type = outer->expressions[i]->GetReturnType();
        const d::ColumnBinding binding(table, d::ProjectionIndex(expressions.size()));
        expressions.push_back(std::move(outer->expressions[i]));
        outer->expressions[i] = d::make_uniq<d::BoundColumnRefExpression>(type, binding);
        keys.replacement_bindings.emplace_back(outputs[i], binding);
    }
    payload.VisitOperatorBindings(*outer);
    keys.VisitOperatorBindings(*ordered);
    auto inner = d::make_uniq<d::LogicalProjection>(table, std::move(expressions));
    inner->children.push_back(std::move(input));
    inner->ResolveOperatorTypes();
    ordered->children[0] = std::move(inner);
    op->ResolveOperatorTypes();
    outer->children[0] = std::move(op);
    outer->ResolveOperatorTypes();
    op = std::move(outer);
}

bool NativePlanningSession::Impl::has_order(d::LogicalOperator &op) {
    if (op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY || op.type == d::LogicalOperatorType::LOGICAL_TOP_N) return true;
    for (auto &child : op.children) if (has_order(*child)) return true;
    return false;
}

NativePlanningSession::Impl::OrderDemand NativePlanningSession::Impl::retain_order_fields(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
    const auto before = op->GetColumnBindings();
    const auto kind = op->type;
    const bool row_local = kind == d::LogicalOperatorType::LOGICAL_PROJECTION ||
        kind == d::LogicalOperatorType::LOGICAL_FILTER || kind == d::LogicalOperatorType::LOGICAL_LIMIT;
    d::vector<d::BoundOrderByNode> inherited;
    for (size_t side = 0; side < op->children.size(); ++side) {
        const auto public_bindings = op->children[side]->GetColumnBindings();
        auto demand = retain_order_fields(op->children[side],binder);
        const bool continuation = kind == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && side == 1;
        if (!row_local && !continuation) {
            // A new relational domain consumes a bag, not its input's SQL
            // order. Restore its original input signature before crossing it.
            auto &child = op->children[side];
            const auto actual = child->GetColumnBindings();
            d::vector<d::ColumnBinding> selected;
            for (const auto &binding : public_bindings) selected.push_back(demand.replacements.Resolve(binding));
            if (selected != actual) {
                d::vector<d::unique_ptr<d::Expression>> expressions;
                for (const auto &binding : selected) {
                    const auto found = std::find(actual.begin(),actual.end(),binding);
                    require(found != actual.end(), "order demand lost an original input column");
                    expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types[found-actual.begin()],binding));
                }
                auto prune = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(expressions));
                prune->children.push_back(std::move(child)); prune->ResolveOperatorTypes();
                const auto restored = prune->GetColumnBindings();
                order_stops.insert(prune.get()); child = std::move(prune);
                demand.replacements = {};
                for (size_t i = 0; i < public_bindings.size(); ++i) {
                    if (std::find(public_bindings.begin(),public_bindings.begin()+i,public_bindings[i]) == public_bindings.begin()+i)
                        demand.replacements.Add(public_bindings[i],restored[i]);
                }
            }
            demand.order.clear();
        }
        d::ColumnBindingRewrite::ApplyToChild(op,side,public_bindings,demand.replacements);
        if ((row_local && side == 0) || continuation) inherited = std::move(demand.order);
    }
    op->ResolveOperatorTypes();
    OrderDemand result;
    if (kind == d::LogicalOperatorType::LOGICAL_ORDER_BY || kind == d::LogicalOperatorType::LOGICAL_TOP_N) {
        const auto &orders = kind == d::LogicalOperatorType::LOGICAL_ORDER_BY ?
            op->Cast<d::LogicalOrder>().orders : op->Cast<d::LogicalTopN>().orders;
        for (const auto &key : orders) result.order.push_back(key.Copy());
    } else result.order = std::move(inherited);
    if (!result.order.empty() && (kind == d::LogicalOperatorType::LOGICAL_FILTER || kind == d::LogicalOperatorType::LOGICAL_ORDER_BY)) {
        auto &map = kind == d::LogicalOperatorType::LOGICAL_FILTER ?
            op->Cast<d::LogicalFilter>().projection_map : op->Cast<d::LogicalOrder>().projection_map;
        const auto inputs = op->children.front()->GetColumnBindings();
        auto outputs = op->GetColumnBindings();
        for (const auto &key : result.order) {
            require(key.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                "order demand requires a materialized key");
            const auto binding = key.expression->Cast<d::BoundColumnRefExpression>().Binding();
            if (std::find(outputs.begin(),outputs.end(),binding) != outputs.end()) continue;
            const auto found = std::find(inputs.begin(),inputs.end(),binding);
            require(found != inputs.end() && !map.empty(), "order key absent from its input selection");
            map.emplace_back(found-inputs.begin()); outputs.push_back(binding);
        }
    } else if (!result.order.empty() && kind == d::LogicalOperatorType::LOGICAL_PROJECTION) {
        const auto inputs = op->children.front()->GetColumnBindings();
        auto &projection = op->Cast<d::LogicalProjection>();
        for (auto &key : result.order) {
            require(key.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                "order demand requires a materialized key");
            const auto binding = key.expression->Cast<d::BoundColumnRefExpression>().Binding();
            size_t slot = 0;
            for (; slot < projection.expressions.size(); ++slot) {
                const auto &expression = projection.expressions[slot];
                if (expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                    expression->Cast<d::BoundColumnRefExpression>().Binding() == binding) break;
            }
            if (slot == projection.expressions.size()) {
                const auto found = std::find(inputs.begin(),inputs.end(),binding);
                require(found != inputs.end(), "projection order key absent from child");
                projection.expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                    op->children.front()->types[found-inputs.begin()],binding));
            }
            key.expression = d::make_uniq<d::BoundColumnRefExpression>(key.expression->GetReturnType(),
                d::ColumnBinding(projection.table_index,d::ProjectionIndex(slot)));
        }
    }
    op->ResolveOperatorTypes();
    const auto after = op->GetColumnBindings();
    require(after.size() >= before.size(), "order demand changed original output width");
    for (size_t i = 0; i < before.size(); ++i) {
        if (before[i] == after[i] || std::find(before.begin(),before.begin()+i,before[i]) != before.begin()+i) continue;
        result.replacements.Add(before[i],after[i]);
    }
    return result;
}

void NativePlanningSession::Impl::normalize(d::unique_ptr<d::LogicalOperator> &op, bool keys_materialized) {
    for (auto &child : op->children) normalize(child,keys_materialized);
    if(op->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
        auto &join=op->Cast<d::LogicalComparisonJoin>();
        const auto &right_input = *join.children[1];
        // DuckDB's correlated aggregate fallback carries its empty-input
        // value in a predicate-free LEFT join. The RHS always emits one row.
        if (join.join_type == d::JoinType::LEFT && join.conditions.empty() &&
            join.left_projection_map.empty() && join.right_projection_map.empty() && !join.filter_pushdown &&
            right_input.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
            right_input.children.size() == 1 &&
            right_input.children.front()->type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT &&
            native_query_detail::one_row_aggregate_product(right_input) &&
            !join.HasSideEffects() && !join.HasVolatileExpressions()) {
            const auto bindings = join.GetColumnBindings();
            const auto types = join.types;
            auto cross = d::make_uniq<d::LogicalCrossProduct>(
                std::move(join.children[0]), std::move(join.children[1]));
            cross->ResolveOperatorTypes();
            require(cross->GetColumnBindings() == bindings && cross->types == types,
                "scalar aggregate cross product changed output bindings/types");
            op = std::move(cross);
            return;
        }
        const bool right=join.join_type==d::JoinType::RIGHT_SEMI || join.join_type==d::JoinType::RIGHT_ANTI;
        const bool non_equi=!join.conditions.empty() && std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){
            return condition.IsComparison() && condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL &&
                condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
        });
        // Before key materialization only pure inequalities are known to
        // need nested-loop execution. Afterwards mirror the actual Hash
        // key admission, so safe equality expressions retain their Hash plan.
        const bool unhashable=right && keys_materialized && !join.conditions.empty() &&
            std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}) &&
            std::none_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){
                if(condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL &&
                    condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)return false;
                const auto &lhs=condition.GetLHS(),&rhs=condition.GetRHS();
                return lhs.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                    rhs.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                    lhs.GetReturnType()==rhs.GetReturnType() && native_join_hash_type(lhs.GetReturnType(),true);
            });
        if(right && (non_equi || unhashable) && !join.HasSideEffects() && !join.HasVolatileExpressions()) {
            const auto before=join.GetColumnBindings();const auto types=join.types;
            std::swap(join.children[0],join.children[1]);
            std::swap(join.left_projection_map,join.right_projection_map);
            for(auto &condition:join.conditions)condition.Swap();
            join.join_type=join.join_type==d::JoinType::RIGHT_SEMI?d::JoinType::SEMI:d::JoinType::ANTI;
            join.ResolveOperatorTypes();
            require(join.GetColumnBindings()==before && join.types==types,"right existence Join normalization changed output bindings/types");
        }
    }
    if (op->type != d::LogicalOperatorType::LOGICAL_TOP_N) return;
    const auto &top = op->Cast<d::LogicalTopN>();
    if (top.unpruned_offset.IsValid() || top.dynamic_filter ||
        top.limit > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        top.offset > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
        unavailable("TopN scan pruning/dynamic filter or oversized slice");
}

} // namespace lemo
