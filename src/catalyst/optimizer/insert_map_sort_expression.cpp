/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/optimizer/insert_map_sort_expression.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include <duckdb/common/type_visitor.hpp>
#include <unordered_map>
#include <algorithm>
namespace cspark::catalyst {
namespace {
bool contains_map(const duckdb::LogicalType &type) {
    return duckdb::TypeVisitor::Contains(type, [](const duckdb::LogicalType &t) {
        return t.id() == duckdb::LogicalTypeId::MAP;
    });
}
bool needs_sort(const Expression::Ptr &e, const MapSortBackend &backend) {
    return contains_map(e->data_type()) && backend.requires_map_sort(AnnotatedType(e->data_type(), e->type_annotations()));
}
Expression::Ptr checked(Expression::Ptr result) {
    if (!result) throw std::logic_error("native MAP backend returned null expression");
    return result;
}
using AliasMap = std::unordered_map<Expression::Ptr, PlanningBorrow<const Alias>, ExpressionHash, StructuralExpressionEquals>;
}
bool InsertMapSortExpression::map_type_exists_recursively(const Expression::Ptr &e) {
    if (!e) throw std::invalid_argument("null MAP expression");
    return contains_map(e->data_type());
}
Expression::Ptr InsertMapSortExpression::insert_map_sort_recursively(const Expression::Ptr &e, const MapSortBackend &backend) {
    if (!e) throw std::invalid_argument("null MAP expression");
    if (!needs_sort(e, backend)) return e;
    const auto type = e->data_type();
    const auto facts = e->type_annotations();
    if (type.id() == duckdb::LogicalTypeId::MAP) {
        Expression::Ptr input = e;
        if (contains_map(duckdb::MapType::ValueType(type))) {
            input = checked(backend.map_from_arrays([&] { auto access = CurrentAccess::get(); return NodeFactory<MapKeys>::make(access, e); }(),
                insert_map_sort_recursively([&] { auto access = CurrentAccess::get(); return NodeFactory<MapValues>::make(access, e); }(), backend)));
        }
        return checked(backend.map_sort(std::move(input)));
    }
    if (duckdb::StructType::IsStruct(type)) {
        Expression::Children fields;
        bool changed = false;
        for (duckdb::idx_t i = 0; i < duckdb::StructType::GetChildCount(type); ++i) {
            if (!facts && type.id() == duckdb::LogicalTypeId::TUPLE)
                throw std::invalid_argument("MAP normalization in tuple requires positional field metadata");
            const auto name = facts ? facts->fields().at(i).name : duckdb::StructType::GetChildName(type, i).GetIdentifierName();
            auto field = [&] { auto access = CurrentAccess::get(); return NodeFactory<GetStructField>::make(access, e, static_cast<int32_t>(i), name); }();
            auto value = insert_map_sort_recursively(field, backend);
            changed = changed || value != field;
            fields.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(name)); }());
            fields.push_back(std::move(value));
        }
        if (!changed) return e;
        auto structure = checked(backend.create_struct(std::move(fields)));
        if (e->nullable()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, e); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(structure->data_type()), structure->type_annotations()); }(), structure); }();
        return structure;
    }
    // Spark ArrayType corresponds to the native variable-length LIST path.
    // The existing ArrayTransform returns LIST, so fixed ARRAY needs a native
    // shape-preserving adaptation before it can be normalized safely.
    if (type.id() == duckdb::LogicalTypeId::ARRAY)
        throw std::invalid_argument("fixed ARRAY MAP normalization requires shape-preserving native adaptation");
    if (type.id() == duckdb::LogicalTypeId::LIST) {
        const auto element = duckdb::ListType::GetChildType(type);
        const auto element_facts = facts ? facts->children().at(0) : TypeAnnotationsPtr{};
        const bool nullable = !facts || facts->contains_null().value_or(true);
        auto parameter = [&] { auto access = CurrentAccess::get(); return NodeFactory<NamedLambdaVariable>::make(access, "x", element, nullable,
            ExprId::new_expr_id(), [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaVariableIdentity>::make(access); }(), element_facts); }();
        auto body = insert_map_sort_recursively(parameter, backend);
        // Unlike Spark's single unordered MAP domain, a native container may
        // contain domains that do not require normalization. Preserve identity.
        if (body == parameter) return e;
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<ArrayTransform>::make(access, e,
            [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaFunction>::make(access, body, LambdaFunction::Arguments{parameter}); }()); }();
    }
    throw std::invalid_argument("native MAP normalization requires container adaptation: " + type.ToString());
}
LogicalPlan::Ptr InsertMapSortInGroupingExpressions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null InsertMapSortInGroupingExpressions plan");
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::AGGREGATE)) return plan;
    const bool rewrite = plan->exists([&](const Ptr &p) {
        const auto agg = CurrentAccess::get().cast<const Aggregate>(p);
        if (!agg) return false;
        const auto groups = agg->grouping_expressions();
        return std::any_of(groups.begin(), groups.end(),
            [&](const Expression::Ptr &e) { return needs_sort(e, *backend()); });
    });
    if (!rewrite) return plan;
    return plan->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, LogicalPlan::AttrMapping>> {
        const auto agg = CurrentAccess::get().cast<const Aggregate>(p);
        if (!agg) return {};
        AliasMap aliases;
        Expression::Children groups;
        for (const auto &e : agg->grouping_expressions()) {
            auto inserted = InsertMapSortExpression::insert_map_sort_recursively(e, *backend());
            if (inserted != e) {
                const auto found = aliases.emplace(e->canonicalized(), [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, inserted, "_groupingmapsort"); }()).first;
                groups.push_back(found->second->to_attribute());
            } else groups.push_back(e);
        }
        Aggregate::AggregateList outputs;
        for (const auto &e : agg->aggregate_expressions()) {
            const auto found = aliases.find(e->canonicalized());
            if (found != aliases.end()) outputs.push_back(found->second->to_attribute()->with_name(e->name()));
            else {
                auto rewritten = e->transform_up([&](const Expression::Ptr &expr) -> std::optional<Expression::Ptr> {
                    const auto match = aliases.find(expr->canonicalized());
                    if (match != aliases.end()) return match->second->to_attribute();
                    return {};
                });
                auto named = CurrentAccess::get().cast<const NamedExpression>(rewritten);
                if (!named) throw std::logic_error("MAP grouping rewrite lost named output");
                outputs.push_back(std::move(named));
            }
        }
        const auto child_output = agg->child()->output();
        Project::ProjectList projection(child_output.begin(), child_output.end());
        for (const auto &item : aliases) projection.push_back(item.second);
        auto child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projection), agg->child()); }();
        auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, std::move(groups), std::move(outputs), child, agg->hint()); }();
        const auto old_output = agg->output(), new_output = result->output();
        LogicalPlan::AttrMapping mapping;
        for (size_t i = 0; i < old_output.size(); ++i) mapping.emplace_back(old_output[i], new_output[i]);
        return std::make_pair(result, std::move(mapping));
    });
}
LogicalPlan::Ptr InsertMapSortInRepartitionExpressions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null InsertMapSortInRepartitionExpressions plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::REPARTITION_OPERATION);
    }, unknown_rule_id, [&](const Ptr &p) -> std::optional<Ptr> {
        const auto rep = CurrentAccess::get().cast<const RepartitionByExpression>(p);
        if (!rep) return {};
        std::unordered_map<Expression::Ptr, Expression::Ptr, ExpressionHash, StructuralExpressionEquals> normalized;
        Expression::Children expressions;
        bool changed = false;
        for (const auto &e : rep->partition_expressions()) {
            auto inserted = InsertMapSortExpression::insert_map_sort_recursively(e, *backend());
            if (inserted != e) {
                changed = true;
                inserted = normalized.emplace(e->canonicalized(), inserted).first->second;
            }
            expressions.push_back(std::move(inserted));
        }
        if (!changed) return p;
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(access, std::move(expressions), rep->child(), rep->opt_num_partitions(),
            rep->opt_advisory_partition_size(), rep->partition_expression_options()); }();
    });
}
} // namespace cspark::catalyst
