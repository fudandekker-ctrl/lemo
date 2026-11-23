#include "cspark/native_planning/logical.hpp"
#include "cspark/native_planning/semantic.hpp"
#include "cspark/duckdb/types.hpp"
#include "query_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <atomic>
#include <algorithm>
#include <functional>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>

namespace cspark::logical {
namespace d = duckdb;
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}
uint64_t next_scope() {
    static std::atomic<uint64_t> sequence{1};
    const auto id = sequence.fetch_add(1);
    require(id && id != std::numeric_limits<uint64_t>::max(), "owned LP scope exhausted");
    return id;
}
using InputScope = std::map<std::pair<uint32_t, uint32_t>, Attribute>;
using Replacement = std::function<const Attribute *(const Expression &)>;
bool same_ingress(const Expression &a, const Expression &b) {
    if (!a || !b) return a == b;
    if (a->kind != b->kind || a->type != b->type || a->relation_id != b->relation_id ||
        a->column_id != b->column_id || a->integer != b->integer || a->children.size() != b->children.size()) return false;
    if (a->kind != ExpressionKind::Column && a->name != b->name) return false;
    for (size_t index = 0; index < a->children.size(); ++index)
        if (!same_ingress(a->children[index], b->children[index])) return false;
    return true;
}
Scalar bind_scalar(d::Connection &connection, const Expression &ingress,
            const std::vector<Attribute> &inputs, const InputScope &scope, bool predicate,
            const Replacement &replacement = {}) {
    // PG already resolved these references. Do not re-resolve user-visible
    // names (which can change or collide after an alias/projection).
    std::function<Expression(const Expression &)> translate = [&](const Expression &value) -> Expression {
        require(bool(value), "owned LP ingress expression is missing");
        auto copy = std::make_shared<BoundExpression>(*value);
        copy->children.clear();
        const auto *replaced = replacement ? replacement(value) : nullptr;
        if (value->kind == ExpressionKind::Column || replaced) {
            const auto attribute = scope.find({value->relation_id, value->column_id});
            require(replaced || attribute != scope.end(), "owned LP column ID is outside input schema");
            const auto &selected = replaced ? *replaced : attribute->second;
            const auto found = std::find_if(inputs.begin(), inputs.end(), [&](const auto &input) {
                return input.id == selected.id;
            });
            require(found != inputs.end(), "owned LP column relation is outside input scope");
            copy->kind = ExpressionKind::Column;
            copy->relation_id = 1;
            copy->name = "__cspark_attribute_" + std::to_string(found - inputs.begin());
            return copy;
        }
        for (const auto &child : value->children) copy->children.push_back(translate(child));
        return copy;
    };
    auto parsed = native_query_detail::scalar_expression(translate(ingress));
    Scalar result;
    result.inputs = inputs;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        const auto table = binder->GenerateTableIndex();
        d::vector<d::Identifier> names;
        d::vector<d::LogicalType> types;
        for (size_t index = 0; index < inputs.size(); ++index) {
            names.emplace_back("__cspark_attribute_" + std::to_string(index));
            types.push_back(inputs[index].type);
        }
        binder->bind_context.AddGenericBinding(table, d::Identifier("s1"), names, types);
        d::ExpressionBinder expressions(*binder, *connection.context);
        if (predicate) expressions.target_type = d::LogicalType::BOOLEAN;
        result.expression = expressions.Bind(parsed);
        d::ExpressionIterator::EnumerateExpression(result.expression, [&](d::unique_ptr<d::Expression> &node) {
            if (node->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return;
            const auto &ref = node->Cast<d::BoundColumnRefExpression>();
            require(ref.Depth() == 0 && ref.Binding().table_index == table &&
                ref.Binding().column_index.GetIndex() < inputs.size(), "owned LP expression escaped its input scope");
            node = d::make_uniq<d::BoundReferenceExpression>(ref.GetReturnType(), ref.Binding().column_index.GetIndex());
        });
    });
    return result;
}
d::unique_ptr<d::Expression> lower_scalar(const Scalar &scalar,
        const std::vector<Attribute> &inputs, const d::vector<d::ColumnBinding> &bindings) {
    require(bool(scalar.expression), "owned LP expression is missing");
    auto result = scalar.expression->Copy();
    d::ExpressionIterator::EnumerateExpression(result, [&](d::unique_ptr<d::Expression> &node) {
        if (node->GetExpressionClass() != d::ExpressionClass::BOUND_REF) return;
        const auto &ref = node->Cast<d::BoundReferenceExpression>();
        require(ref.Index() < scalar.inputs.size(), "owned LP expression reference outside input");
        const auto &attribute = scalar.inputs[ref.Index()];
        auto found = std::find_if(inputs.begin(), inputs.end(), [&](const auto &input) { return input.id == attribute.id; });
        require(found != inputs.end(), "owned LP expression refers to unavailable attribute");
        require(found->type.EqualsIncludingCollation(ref.GetReturnType()) &&
            found->type.EqualsIncludingCollation(attribute.type), "owned LP attribute type changed");
        node = d::make_uniq<d::BoundColumnRefExpression>(found->type, bindings.at(found - inputs.begin()));
    });
    return result;
}
bool belongs_to(const d::Expression &expression, const d::vector<d::ColumnBinding> &bindings) {
    if (!expression.IsConsistent() || expression.IsVolatile()) return false;
    bool has_reference = false, valid = true;
    std::function<void(const d::Expression &)> visit = [&](const d::Expression &node) {
        if (node.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
            const auto &ref = node.Cast<d::BoundColumnRefExpression>();
            has_reference = true;
            valid &= !ref.Depth() && std::find(bindings.begin(), bindings.end(), ref.Binding()) != bindings.end();
        }
        d::ExpressionIterator::EnumerateChildren(node, visit);
    };
    visit(expression);
    return valid && has_reference;
}
d::vector<d::JoinCondition> equi_conditions(d::unique_ptr<d::Expression> condition,
        const d::vector<d::ColumnBinding> &left, const d::vector<d::ColumnBinding> &right) {
    d::vector<d::unique_ptr<d::Expression>> predicates;
    predicates.push_back(std::move(condition));
    d::LogicalFilter::SplitPredicates(predicates);
    d::vector<d::JoinCondition> keys, residual;
    for (auto &predicate : predicates) {
        const d::Expression *candidate = predicate.get();
        auto comparison = candidate->GetExpressionType();
        // DuckDB's local Binder preserves NOT(DISTINCT FROM); use its native
        // null-safe comparison directly instead of copying Spark's key encoding.
        if (comparison == d::ExpressionType::OPERATOR_NOT) {
            std::vector<const d::Expression *> children;
            d::ExpressionIterator::EnumerateChildren(*candidate, [&](const d::Expression &child) { children.push_back(&child); });
            if (children.size() == 1 && children[0]->GetExpressionType() == d::ExpressionType::COMPARE_DISTINCT_FROM) {
                candidate = children[0];
                comparison = d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
            }
        }
        bool extracted = false;
        if ((comparison == d::ExpressionType::COMPARE_EQUAL || comparison == d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) &&
            d::BoundComparisonExpression::IsComparison(*candidate)) {
            const auto &call = candidate->Cast<d::BoundFunctionExpression>();
            const auto &lhs = d::BoundComparisonExpression::Left(call);
            const auto &rhs = d::BoundComparisonExpression::Right(call);
            if (belongs_to(lhs, left) && belongs_to(rhs, right)) {
                keys.emplace_back(lhs.Copy(), rhs.Copy(), comparison);
                extracted = true;
            } else if (belongs_to(rhs, left) && belongs_to(lhs, right)) {
                keys.emplace_back(rhs.Copy(), lhs.Copy(), comparison);
                extracted = true;
            }
        }
        if (!extracted) residual.emplace_back(std::move(predicate));
    }
    require(!keys.empty(), "owned LP Join has no supported equi key");
    for (auto &predicate : residual) keys.push_back(std::move(predicate));
    return keys;
}
} // namespace
Plan analyze(d::Connection &connection, const NativeQuery &query) {
    validate_native_query(query);
    require(!query.native_analysis_only, "owned LP cannot execute an analysis template");
    const auto &block = query.native_blocks.at(query.native_root - 1);
    require(query.native_blocks.size() == 1 && block.parent == 0 && block.kind == NativeQueryKind::Select &&
        !block.inputs.empty() && !block.joins.empty() && (!block.having || block.aggregation) &&
        block.grouping_sets.empty() &&
        block.windows.empty() && block.subqueries.empty() && !block.project_set && !block.distinct &&
        block.distinct_on.empty() && block.order.empty() && !block.has_slice && !block.with_ties &&
        !block.materialized, "owned LP relational shape is not implemented");
    Plan result;
    result.scope = next_scope();
    uint64_t next_id = 1;
    InputScope scope;
    std::function<std::unique_ptr<Node>(uint32_t)> relation = [&](uint32_t id) {
        const auto &description = block.joins.at(id - 1);
        auto node = std::make_unique<Node>();
        if (description.source) {
            const auto &input = block.inputs.at(description.source - 1);
            require(input.source && !input.query && input.kind == NativeQueryInputKind::Existing,
                "owned LP relational shape is not implemented");
            node->operation = Scan{input.source};
            for (const auto &field : input.schema) {
                Attribute attribute{{result.scope, next_id++}, field.name, decode_duckdb_type(field.type), field.nullable};
                require(scope.emplace(std::make_pair(description.source, field.id), attribute).second,
                    "owned LP duplicate input occurrence");
                node->output.push_back(std::move(attribute));
            }
        } else {
            require(description.kind == NativeJoinKind::Inner && bool(description.condition),
                "owned LP Join kind is not implemented");
            node->child = relation(description.left);
            auto right = relation(description.right);
            node->output = node->child->output;
            node->output.insert(node->output.end(), right->output.begin(), right->output.end());
            node->operation = Join{bind_scalar(connection, description.condition, node->output, scope, true), std::move(right)};
        }
        return node;
    };
    result.root = relation(block.join_root);
    if (block.filter) {
        auto filter = std::make_unique<Node>();
        filter->output = result.root->output;
        filter->operation = Filter{bind_scalar(connection, block.filter, filter->output, scope, true)};
        filter->child = std::move(result.root);
        result.root = std::move(filter);
    }
    Replacement post_aggregate;
    if (block.aggregation || !block.groups.empty() || !block.aggregates.empty()) {
        auto aggregate = std::make_unique<Node>();
        Aggregate specification;
        for (const auto &group : block.groups) {
            auto scalar = bind_scalar(connection, group, result.root->output, scope, false);
            aggregate->output.push_back({{result.scope, next_id++}, "__group_" + std::to_string(specification.groups.size()),
                scalar.expression->GetReturnType(), true});
            specification.groups.push_back(std::move(scalar));
        }
        for (const auto &call : block.aggregates) {
            d::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &argument : call.arguments)
                arguments.push_back(std::move(bind_scalar(connection, argument, result.root->output, scope, false).expression));
            auto filter = call.filter ? bind_scalar(connection, call.filter, result.root->output, scope, true).expression : nullptr;
            require(!call.distinct, "owned LP DISTINCT aggregate is not implemented");
            auto expression = bind_native_aggregate(connection, "main", call.function, std::move(arguments), std::move(filter));
            aggregate->output.push_back({{result.scope, next_id++}, "__aggregate_" + std::to_string(specification.calls.size()),
                expression->GetReturnType(), true});
            specification.calls.push_back({result.root->output, std::move(expression)});
        }
        aggregate->operation = std::move(specification);
        aggregate->child = std::move(result.root);
        result.root = std::move(aggregate);
        // Capture stable output descriptors, not a pointer into a mutable tree.
        post_aggregate = [outputs = result.root->output, &block](const Expression &expression) -> const Attribute * {
            if (expression->kind == ExpressionKind::Scalar && expression->name == "__cspark_native_aggregate") {
                require(expression->integer > 0 && uint64_t(expression->integer) <= block.aggregates.size(),
                    "owned LP aggregate reference is outside scope");
                return &outputs.at(block.groups.size() + expression->integer - 1);
            }
            for (size_t index = 0; index < block.groups.size(); ++index)
                if (same_ingress(expression, block.groups[index])) return &outputs[index];
            return nullptr;
        };
        if (block.having) {
            auto having = std::make_unique<Node>();
            having->output = result.root->output;
            having->operation = Filter{bind_scalar(connection, block.having, having->output, scope, true, post_aggregate)};
            having->child = std::move(result.root);
            result.root = std::move(having);
        }
    }
    auto project = std::make_unique<Node>();
    Project projections;
    for (size_t index = 0; index < block.projections.size(); ++index) {
        const auto &projection = block.projections[index];
        auto scalar = bind_scalar(connection, projection.expression, result.root->output, scope, false, post_aggregate);
        if (native_query_detail::public_integer_sum_projection(projection.expression, block) &&
            scalar.expression->GetReturnType() == d::LogicalType::HUGEINT)
            scalar.expression = bind_native_cast(connection, std::move(scalar.expression), d::LogicalType::DECIMAL(38, 0));
        const auto &expected = block.output_schema.at(index);
        // Public PG result types are a checked contract, never a reason to
        // change relation distribution or silently insert a whole-query fallback.
        require(scalar.expression->GetReturnType().EqualsIncludingCollation(decode_duckdb_type(expected.type)),
            "owned LP output type differs from public schema");
        project->output.push_back({{result.scope, next_id++}, projection.name,
            scalar.expression->GetReturnType(), expected.nullable});
        projections.expressions.push_back(std::move(scalar));
    }
    project->operation = std::move(projections);
    project->child = std::move(result.root);
    result.root = std::move(project);
    return result;
}
NativeLogicalPlan lower(d::Connection &connection, const Plan &plan) {
    require(plan.scope && bool(plan.root), "owned LP is empty");
    NativeLogicalPlan result;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        std::function<d::unique_ptr<d::LogicalOperator>(const Node &)> visit = [&](const Node &node) {
            std::set<uint64_t> identities;
            for (const auto &attribute : node.output) {
                require(attribute.id.scope == plan.scope && attribute.id.value, "owned LP attribute scope mismatch");
                require(identities.insert(attribute.id.value).second, "owned LP duplicate output attribute identity");
            }
            if (const auto *scan = std::get_if<Scan>(&node.operation)) {
                require(!node.child, "owned LP scan shape");
                auto source = native_query_detail::logical_source(connection, scan->source);
                auto bound = binder->Bind(*source);
                bound.plan->ResolveOperatorTypes();
                require(bound.plan->types.size() == node.output.size(), "owned LP source width changed");
                for (size_t index = 0; index < node.output.size(); ++index)
                    require(bound.plan->types[index].EqualsIncludingCollation(node.output[index].type),
                        "owned LP source type changed");
                return std::move(bound.plan);
            }
            require(bool(node.child), "owned LP unary child is missing");
            auto child = visit(*node.child);
            const auto bindings = child->GetColumnBindings();
            require(bindings.size() == node.child->output.size(), "owned LP native field mapping width");
            d::unique_ptr<d::LogicalOperator> op;
            if (const auto *join = std::get_if<Join>(&node.operation)) {
                require(bool(join->right), "owned LP Join right child is missing");
                auto right = visit(*join->right);
                auto inputs = node.child->output;
                inputs.insert(inputs.end(), join->right->output.begin(), join->right->output.end());
                auto all_bindings = bindings;
                const auto right_bindings = right->GetColumnBindings();
                all_bindings.insert(all_bindings.end(), right_bindings.begin(), right_bindings.end());
                require(inputs.size() == node.output.size() && all_bindings.size() == inputs.size(), "owned LP Join field mapping width");
                for (size_t index = 0; index < inputs.size(); ++index)
                    require(inputs[index].id == node.output[index].id, "owned LP Inner Join changed attribute identity");
                auto native = d::make_uniq<d::LogicalComparisonJoin>(d::JoinType::INNER);
                native->conditions = equi_conditions(lower_scalar(join->condition, inputs, all_bindings), bindings, right_bindings);
                native->children.push_back(std::move(child));
                native->children.push_back(std::move(right));
                op = std::move(native);
            } else if (const auto *aggregate = std::get_if<Aggregate>(&node.operation)) {
                d::vector<d::unique_ptr<d::Expression>> calls;
                for (const auto &call : aggregate->calls) calls.push_back(lower_scalar(call, node.child->output, bindings));
                auto native = d::make_uniq<d::LogicalAggregate>(binder->GenerateTableIndex(), binder->GenerateTableIndex(), std::move(calls));
                for (const auto &group : aggregate->groups) native->groups.push_back(lower_scalar(group, node.child->output, bindings));
                op = std::move(native);
            } else if (const auto *filter = std::get_if<Filter>(&node.operation)) {
                require(node.output.size() == node.child->output.size(), "owned LP filter shape");
                for (size_t index = 0; index < node.output.size(); ++index)
                    require(node.output[index].id == node.child->output[index].id, "owned LP filter changed attribute identity");
                op = d::make_uniq<d::LogicalFilter>(lower_scalar(filter->condition, node.child->output, bindings));
            } else {
                const auto &project = std::get<Project>(node.operation);
                require(project.expressions.size() == node.output.size(), "owned LP project shape");
                d::vector<d::unique_ptr<d::Expression>> expressions;
                for (const auto &scalar : project.expressions)
                    expressions.push_back(lower_scalar(scalar, node.child->output, bindings));
                op = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(expressions));
            }
            if (child) op->children.push_back(std::move(child));
            op->ResolveOperatorTypes();
            require(op->types.size() == node.output.size(), "owned LP output width changed");
            for (size_t index = 0; index < node.output.size(); ++index)
                require(op->types[index].EqualsIncludingCollation(node.output[index].type), "owned LP output type changed");
            return op;
        };
        result.root = visit(*plan.root);
        result.types = result.root->types;
        for (const auto &attribute : plan.root->output) result.names.emplace_back(attribute.name);
    });
    return result;
}
} // namespace cspark::logical
