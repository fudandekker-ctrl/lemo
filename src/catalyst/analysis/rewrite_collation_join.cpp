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
#include "cspark/catalyst/analysis/rewrite_collation_join.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
namespace cspark::catalyst {
Expression::Ptr RewriteCollationJoin::process(const Expression::Ptr &e) const {
    const auto type=e->data_type();const auto facts=e->type_annotations();
    if(backend()->is_binary_stable(AnnotatedType(type,facts)))return e;
    if(type.id()==duckdb::LogicalTypeId::VARCHAR)return backend()->collation_key(e);
    if(type.id()==duckdb::LogicalTypeId::STRUCT || type.id()==duckdb::LogicalTypeId::TUPLE) {
        Expression::Children fields;
        for(duckdb::idx_t i=0;i<duckdb::StructType::GetChildCount(type);++i) {
            if(!facts && type.id()==duckdb::LogicalTypeId::TUPLE)throw std::invalid_argument("collated tuple requires positional field metadata");
            const auto name=facts ? facts->fields().at(i).name : duckdb::StructType::GetChildName(type,i).GetIdentifierName();
            fields.push_back([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Literal>::make(planning_access, duckdb::Value(name)); }());
            fields.push_back(process([&] { auto planning_access = CurrentAccess::get(); return NodeFactory<GetStructField>::make(planning_access, e,static_cast<int32_t>(i),name); }()));
        }
        auto structure=backend()->create_struct(std::move(fields));
        if(e->nullable())return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<If>::make(planning_access, [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<IsNull>::make(planning_access, e); }(),
            [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Literal>::make(planning_access, duckdb::Value(structure->data_type()),structure->type_annotations()); }(),structure); }();
        return structure;
    }
    if(type.id()==duckdb::LogicalTypeId::LIST || type.id()==duckdb::LogicalTypeId::ARRAY) {
        const auto element=type.id()==duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
        const auto element_facts=facts ? facts->children().at(0) : TypeAnnotationsPtr{};
        const bool nullable=!facts || facts->contains_null().value_or(true);
        auto parameter=[&] { auto planning_access = CurrentAccess::get(); return NodeFactory<NamedLambdaVariable>::make(planning_access, "a",element,nullable,ExprId::new_expr_id(),[&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LambdaVariableIdentity>::make(planning_access); }(),element_facts); }();
        auto body=process(parameter);
        if(body->fast_equals(*parameter))return e;
        return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<ArrayTransform>::make(planning_access, e,[&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LambdaFunction>::make(planning_access, body,LambdaFunction::Arguments{parameter}); }()); }();
    }
    // Spark has no collated MAP join path. Additional native types must have
    // an explicit key adaptation before they can enter this binary-key rewrite.
    throw std::invalid_argument("non-binary native join type requires collation key adaptation: "+type.ToString());
}
LogicalPlan::Ptr RewriteCollationJoin::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null RewriteCollationJoin plan");
    return plan->transform([&](const Ptr &p)->std::optional<Ptr> {
        const auto join=CurrentAccess::get().cast<const Join>(p);if(!join || !join->condition())return {};
        const auto condition=(*join->condition())->transform([&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
            const auto equality=CurrentAccess::get().cast<const BinaryComparison>(e);
            if(!equality || !(dynamic_cast<const EqualTo *>(&*e) || dynamic_cast<const EqualNullSafe *>(&*e)))return {};
            if(!dynamic_cast<const AttributeReference *>(&*equality->left()) || !dynamic_cast<const AttributeReference *>(&*equality->right()))return {};
            auto left=process(equality->left()),right=process(equality->right());
            if(left==equality->left() && right==equality->right())return e;
            return backend()->bind_equality(CurrentAccess::get().cast<const BinaryComparison>(equality->with_new_children({left,right})));
        });
        if(condition->fast_equals(**join->condition()))return p;
        return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Join>::make(planning_access, join->left(),join->right(),join->join_type(),condition,join->hint()); }();
    });
}
} // namespace cspark::catalyst
