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
#include "lemo/catalyst/analysis/function_argument_type_coercion.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/least.hpp"
namespace lemo::catalyst {
namespace {
bool same_type(const AnnotatedType &a, const AnnotatedType &b, const FieldNameEquality &names) {
    return same_type_ignoring_nullability_and_metadata(a.native_type,a.annotations,b.native_type,b.annotations,names);
}
AnnotatedType type_of(const Expression::Ptr &e) { return {e->data_type(),e->type_annotations()}; }
bool array_type(const Expression::Ptr &e) {
    const auto id=e->data_type().id();return id==duckdb::LogicalTypeId::LIST || id==duckdb::LogicalTypeId::ARRAY;
}
}
bool FunctionArgumentTypeCoercion::have_same_type(const Expression::Children &children) const {
    return children.size()<=1 || std::all_of(children.begin()+1,children.end(),[&](const auto &child){return same_type(type_of(children[0]),type_of(child),names_equal_value());});
}
Expression::Children FunctionArgumentTypeCoercion::convert(const Expression &owner, const Expression::Children &children,
    const FunctionArgumentTypeCoercionBindings::FindWiderType &finder) const {
    if (!finder) throw UnsupportedAnalysisPath("FunctionArgumentTypeCoercion native common-type service unavailable");
    const auto target=finder(owner,children);
    if (!target) return children;
    if (!target->native_type.IsComplete()) throw std::logic_error("native function argument coercion returned incomplete common type");
    Expression::Children result;
    for (const auto &child:children) {
        if (same_type(type_of(child),*target,names_equal_value())) result.push_back(child);
        else result.push_back(cast(child,target->native_type)->with_target_annotations(target->annotations));
    }
    return result;
}
Expression::Ptr FunctionArgumentTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null FunctionArgumentTypeCoercion expression");
    if (const auto *array=dynamic_cast<const CreateArray *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); array && !have_same_type(array->children().to_vector()))
        return array->with_new_children(convert(*array,array->children().to_vector(),wider_value()));
    if (const auto *concat=dynamic_cast<const Concat *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); concat &&
        [&] { const auto planning_range_0 = concat->children(); return std::all_of(planning_range_0.begin(),planning_range_0.end(),array_type); }() && !have_same_type(concat->children().to_vector()))
        // The C++-only native definition retains the original Operator/Function
        // kind; its existing signature validation guards stale preparation.
        return concat->with_new_children(convert(*concat,concat->children().to_vector(),wider_value()));
    if (const auto *map=dynamic_cast<const CreateMap *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); map && map->keys().size()==map->values().size() &&
        (!have_same_type(map->keys()) || !have_same_type(map->values()))) {
        // Source evaluates keys (including Cast construction), then values,
        // independently. None does not suppress the other group's work/errors.
        const auto keys=convert(*map,map->keys(),wider_value());
        const auto values=convert(*map,map->values(),wider_value());
        Expression::Children children;
        for (size_t i=0;i<keys.size();++i) {children.push_back(keys[i]);children.push_back(values[i]);}
        return map->with_new_children(std::move(children));
    }
    if (const auto *coalesce=dynamic_cast<const Coalesce *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); coalesce && !have_same_type(coalesce->children().to_vector()))
        return coalesce->with_new_children(convert(*coalesce,coalesce->children().to_vector(),wider_value()));
    if (const auto *least=dynamic_cast<const Least *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); least && !have_same_type(least->children().to_vector()))
        return least->with_new_children(convert(*least,least->children().to_vector(),without_string_value()));
    if (const auto *greatest=dynamic_cast<const Greatest *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); greatest && !have_same_type(greatest->children().to_vector()))
        return greatest->with_new_children(convert(*greatest,greatest->children().to_vector(),without_string_value()));
    // Other fixed-source cases require their permanent expression roles;
    // no generic scalar-function name is treated as ArrayJoin/Sequence/etc.
    return expression;
}
Expression::Rule FunctionArgumentConversion::transform() const {
    return [helper=helper()](const Expression::Ptr &expression)->std::optional<Expression::Ptr>{
        if (!expression->children_resolved()) return {};
        auto result=helper->apply(expression);
        return result==expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace lemo::catalyst
