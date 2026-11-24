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
#include "cspark/catalyst/analysis/resolve_union.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/common/string_util.hpp>

namespace cspark::catalyst {
namespace {
namespace d = duckdb;
bool array_type(const d::LogicalType &type) { return type.id() == d::LogicalTypeId::LIST || type.id() == d::LogicalTypeId::ARRAY; }
AnnotatedType element_type(const AnnotatedType &type) {
    return AnnotatedType(type.native_type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type.native_type) : d::ArrayType::GetChildType(type.native_type),
        type.annotations ? type.annotations->children().at(0) : TypeAnnotationsPtr{});
}
std::string field_name(const AnnotatedType &type, size_t ordinal) {
    if (type.annotations) return type.annotations->fields().at(ordinal).name;
    return d::StructType::IsUnnamed(type.native_type) ? d::TupleType::GetChildName(ordinal) : d::StructType::GetChildName(type.native_type, ordinal).GetIdentifierName();
}
AnnotatedType field_type(const AnnotatedType &type, size_t ordinal) {
    return AnnotatedType(d::StructType::GetChildType(type.native_type, ordinal),
        type.annotations ? type.annotations->fields().at(ordinal).type_annotations : TypeAnnotationsPtr{});
}
Expression::Ptr null_literal(const AnnotatedType &type) { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, d::Value(type.native_type), type.annotations); }(); }
}
bool ResolveUnion::name_equal(const std::string &left, const std::string &right) const {
    return options().case_sensitive ? left == right : d::StringUtil::Lower(left) == d::StringUtil::Lower(right);
}
Expression::Ptr ResolveUnion::transform_array(const Expression::Ptr &column, const AnnotatedType &target, bool allow_missing) const {
    const AnnotatedType input(column->data_type(), column->type_annotations());
    if (!array_type(input.native_type) || !array_type(target.native_type)) throw std::invalid_argument("ResolveUnion array type contract");
    const auto element = element_type(input);
    auto variable = [&] { auto access = CurrentAccess::get(); return NodeFactory<NamedLambdaVariable>::make(access, UnresolvedNamedLambdaVariable::fresh_var_name("x"), element.native_type,
        !input.annotations || *input.annotations->contains_null(), ExprId::new_expr_id(), [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaVariableIdentity>::make(access); }(), element.annotations); }();
    auto body = merge_fields(variable, element_type(target), allow_missing);
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<ArrayTransform>::make(access, column, [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaFunction>::make(access, std::move(body), LambdaFunction::Arguments{variable}); }()); }();
}
Expression::Ptr ResolveUnion::add_fields(const Expression::Ptr &column, const AnnotatedType &target, bool allow_missing) const {
    const AnnotatedType input(column->data_type(), column->type_annotations());
    if (!d::StructType::IsStruct(input.native_type) || !d::StructType::IsStruct(target.native_type)) throw std::invalid_argument("ResolveUnion struct type contract");
    Expression::Children fields;
    const auto resolver = [&](const auto &l, const auto &r) { return name_equal(l, r); };
    const auto count = d::StructType::GetChildCount(input.native_type);
    const auto target_count = d::StructType::GetChildCount(target.native_type);
    for (size_t i = 0; i < target_count; ++i) {
        const auto name = field_name(target, i);
        std::optional<size_t> current;
        for (size_t j = 0; j < count; ++j) if (name_equal(field_name(input, j), name)) { current = j; break; }
        Expression::Ptr value;
        if (current) {
            auto extracted = ExtractValue::apply(column, [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, d::Value(field_name(input, *current))); }(), resolver);
            value = merge_fields(extracted, field_type(target, i), allow_missing);
        } else if (allow_missing) value = null_literal(field_type(target, i));
        else {
            std::string names;
            for (size_t j = 0; j < count; ++j) { if (j) names += ", "; names += quote_resolution_name({field_name(input, j)}); }
            throw AnalysisException("FIELD_NOT_FOUND", "42704", {{"fieldName", quote_resolution_name({name})}, {"fields", names}}, CurrentOrigin::get(), "No such struct field");
        }
        fields.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, d::Value(name)); }()); fields.push_back(std::move(value));
    }
    for (size_t j = 0; j < count; ++j) {
        const auto name = field_name(input, j);
        bool found = false;
        for (size_t i = 0; i < target_count; ++i) if (name_equal(name, field_name(target, i))) { found = true; break; }
        if (!found) {
            fields.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, d::Value(name)); }());
            fields.push_back(ExtractValue::apply(column, [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, d::Value(name)); }(), resolver));
        }
    }
    if (!binder()) throw std::logic_error("ResolveUnion native named struct binding is not configured");
    auto pending = [&] { auto access = CurrentAccess::get(); return NodeFactory<CreateNamedStruct>::make(access, std::move(fields)); }();
    auto bound = binder()(pending);
    if (!bound || bound->children().size() != pending->children().size()) throw std::logic_error("ResolveUnion native named struct binding changed children");
    for (size_t i = 0; i < bound->children().size(); ++i)
        if (!bound->children()[i]->fast_equals(*pending->children()[i])) throw std::logic_error("ResolveUnion native named struct binding changed children");
    if (!bound->resolved()) throw std::logic_error("ResolveUnion native named struct binding is unresolved");
    if (column->nullable()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<IsNull>::make(access, column); }(), null_literal(AnnotatedType(bound->data_type(), bound->type_annotations())), bound); }();
    return bound;
}
Expression::Ptr ResolveUnion::merge_fields(const Expression::Ptr &column, const AnnotatedType &target, bool allow_missing) const {
    const AnnotatedType input(column->data_type(), column->type_annotations());
    if (!same_type_structure_by_name(input, target, [&](const auto &l, const auto &r) { return name_equal(l, r); })) {
        if (d::StructType::IsStruct(input.native_type) && d::StructType::IsStruct(target.native_type)) return add_fields(column, target, allow_missing);
        if (array_type(input.native_type) && array_type(target.native_type)) return transform_array(column, target, allow_missing);
        // Map and other unsupported pairs remain for type coercion/CheckAnalysis.
    }
    return column;
}
std::pair<ResolveUnion::NamedList, ResolveUnion::NamedList> ResolveUnion::compare_and_add_fields(const Ptr &left, const Ptr &right, bool allow_missing) const {
    NamedList projected, aliased;
    const auto output = right->output();
    for (const auto &attribute : left->output()) {
        AttributePtr found;
        for (const auto &candidate : output) if (name_equal(attribute->name(), candidate->name())) { found = candidate; break; }
        if (found) {
            const AnnotatedType actual(found->data_type(), found->type_annotations()), target(attribute->data_type(), attribute->type_annotations());
            if (!same_type_structure_by_name(actual, target, [&](const auto &l, const auto &r) { return name_equal(l, r); })) {
                aliased.push_back(found);
                projected.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, merge_fields(found, target, allow_missing), found->name()); }());
            } else projected.push_back(found);
        } else if (allow_missing) projected.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, null_literal(AnnotatedType(attribute->data_type(), attribute->type_annotations())), attribute->name()); }());
        else {
            std::string names;
            for (const auto &candidate : output) { if (!names.empty()) names += ", "; names += candidate->name(); }
            throw AnalysisException("_LEGACY_ERROR_TEMP_1201", "", {{"colName", attribute->name()}, {"fieldNames", names}}, CurrentOrigin::get(), "Cannot resolve column name among attributes");
        }
    }
    return {std::move(projected), std::move(aliased)};
}
LogicalPlan::Ptr ResolveUnion::union_two_sides(const Ptr &left, const Ptr &right, bool allow_missing, SetOperationOptions options) const {
    auto compared = compare_and_add_fields(left, right, allow_missing);
    auto projected = compared.first;
    auto excluded = projected; excluded.insert(excluded.end(), compared.second.begin(), compared.second.end());
    // Scala Seq.diff is a structural multiset difference, not ExprId set subtraction.
    for (const auto &attribute : right->output()) {
        const auto found = std::find_if(excluded.begin(), excluded.end(), [&](const auto &e) { return attribute->fast_equals(*e); });
        if (found == excluded.end()) projected.push_back(attribute);
        else excluded.erase(found);
    }
    auto right_child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projected), right); }();
    Ptr left_child = left;
    if (allow_missing) {
        auto left_list = compare_and_add_fields(right_child, left, allow_missing).first;
        const auto old = left->output(); bool changed = old.size() != left_list.size();
        for (size_t i = 0; !changed && i < old.size(); ++i) changed = !old[i]->fast_equals(*left_list[i]->to_attribute());
        if (changed) left_child = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(left_list), left); }();
    }
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, left_child, right_child, options); }();
}
void ResolveUnion::check_column_names(const Ptr &left, const Ptr &right) const {
    for (const auto &plan : {left, right}) {
        std::map<std::string, size_t> names;
        for (const auto &attribute : plan->output()) ++names[options().case_sensitive ? attribute->name() : d::StringUtil::Lower(attribute->name())];
        for (const auto &entry : names) if (entry.second > 1)
            throw AnalysisException("COLUMN_ALREADY_EXISTS", "42711", {{"columnName", quote_resolution_name({entry.first})}}, CurrentOrigin::get(), "Column already exists");
    }
}
LogicalPlan::Ptr ResolveUnion::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null union resolution plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::UNION); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            if (!p->children_resolved()) return {};
            const auto *union_plan = dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
            if (!union_plan || !union_plan->by_name()) return {};
            auto result = p->children()[0];
            for (size_t i = 1; i < p->children().size(); ++i) {
                check_column_names(result, p->children()[i]);
                result = union_two_sides(result, p->children()[i], union_plan->allow_missing_col(), union_plan->options());
            }
            return result;
        });
}
} // namespace cspark::catalyst
