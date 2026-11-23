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
#include "cspark/catalyst/analysis/function_argument_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/least.hpp"
namespace cspark::catalyst {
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
    return children.size()<=1 || std::all_of(children.begin()+1,children.end(),[&](const auto &child){return same_type(type_of(children[0]),type_of(child),names_equal_);});
}
Expression::Children FunctionArgumentTypeCoercion::convert(const Expression &owner, const Expression::Children &children,
    const FunctionArgumentTypeCoercionBindings::FindWiderType &finder) const {
    if (!finder) throw UnsupportedAnalysisPath("FunctionArgumentTypeCoercion native common-type service unavailable");
    const auto target=finder(owner,children);
    if (!target) return children;
    if (!target->native_type.IsComplete()) throw std::logic_error("native function argument coercion returned incomplete common type");
    Expression::Children result;
    for (const auto &child:children) {
        if (same_type(type_of(child),*target,names_equal_)) result.push_back(child);
        else result.push_back(cast(child,target->native_type)->with_target_annotations(target->annotations));
    }
    return result;
}
Expression::Ptr FunctionArgumentTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null FunctionArgumentTypeCoercion expression");
    if (const auto *array=dynamic_cast<const CreateArray *>(expression.get()); array && !have_same_type(array->children()))
        return array->with_new_children(convert(*array,array->children(),wider_));
    if (const auto *concat=dynamic_cast<const Concat *>(expression.get()); concat &&
        std::all_of(concat->children().begin(),concat->children().end(),array_type) && !have_same_type(concat->children()))
        // The C++-only native definition retains the original Operator/Function
        // kind; its existing signature validation guards stale preparation.
        return concat->with_new_children(convert(*concat,concat->children(),wider_));
    if (const auto *map=dynamic_cast<const CreateMap *>(expression.get()); map && map->keys().size()==map->values().size() &&
        (!have_same_type(map->keys()) || !have_same_type(map->values()))) {
        // Source evaluates keys (including Cast construction), then values,
        // independently. None does not suppress the other group's work/errors.
        const auto keys=convert(*map,map->keys(),wider_);
        const auto values=convert(*map,map->values(),wider_);
        Expression::Children children;
        for (size_t i=0;i<keys.size();++i) {children.push_back(keys[i]);children.push_back(values[i]);}
        return map->with_new_children(std::move(children));
    }
    if (const auto *coalesce=dynamic_cast<const Coalesce *>(expression.get()); coalesce && !have_same_type(coalesce->children()))
        return coalesce->with_new_children(convert(*coalesce,coalesce->children(),wider_));
    if (const auto *least=dynamic_cast<const Least *>(expression.get()); least && !have_same_type(least->children()))
        return least->with_new_children(convert(*least,least->children(),without_string_));
    // Other fixed-source cases require their permanent expression roles;
    // no generic scalar-function name is treated as ArrayJoin/Sequence/etc.
    return expression;
}
Expression::Rule FunctionArgumentConversion::transform() const {
    return [helper=helper_](const Expression::Ptr &expression)->std::optional<Expression::Ptr>{
        if (!expression->children_resolved()) return {};
        auto result=helper->apply(expression);
        return result==expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
