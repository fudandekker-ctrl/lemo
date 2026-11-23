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
    if(backend_->is_binary_stable(AnnotatedType(type,facts)))return e;
    if(type.id()==duckdb::LogicalTypeId::VARCHAR)return backend_->collation_key(e);
    if(type.id()==duckdb::LogicalTypeId::STRUCT || type.id()==duckdb::LogicalTypeId::TUPLE) {
        Expression::Children fields;
        for(duckdb::idx_t i=0;i<duckdb::StructType::GetChildCount(type);++i) {
            if(!facts && type.id()==duckdb::LogicalTypeId::TUPLE)throw std::invalid_argument("collated tuple requires positional field metadata");
            const auto name=facts ? facts->fields().at(i).name : duckdb::StructType::GetChildName(type,i).GetIdentifierName();
            fields.push_back(std::make_shared<Literal>(duckdb::Value(name)));
            fields.push_back(process(std::make_shared<GetStructField>(e,static_cast<int32_t>(i),name)));
        }
        auto structure=backend_->create_struct(std::move(fields));
        if(e->nullable())return std::make_shared<If>(std::make_shared<IsNull>(e),
            std::make_shared<Literal>(duckdb::Value(structure->data_type()),structure->type_annotations()),structure);
        return structure;
    }
    if(type.id()==duckdb::LogicalTypeId::LIST || type.id()==duckdb::LogicalTypeId::ARRAY) {
        const auto element=type.id()==duckdb::LogicalTypeId::LIST ? duckdb::ListType::GetChildType(type) : duckdb::ArrayType::GetChildType(type);
        const auto element_facts=facts ? facts->children().at(0) : TypeAnnotationsPtr{};
        const bool nullable=!facts || facts->contains_null().value_or(true);
        auto parameter=std::make_shared<NamedLambdaVariable>("a",element,nullable,ExprId::new_expr_id(),std::make_shared<LambdaVariableIdentity>(),element_facts);
        auto body=process(parameter);
        if(body->fast_equals(*parameter))return e;
        return std::make_shared<ArrayTransform>(e,std::make_shared<LambdaFunction>(body,LambdaFunction::Arguments{parameter}));
    }
    // Spark has no collated MAP join path. Additional native types must have
    // an explicit key adaptation before they can enter this binary-key rewrite.
    throw std::invalid_argument("non-binary native join type requires collation key adaptation: "+type.ToString());
}
LogicalPlan::Ptr RewriteCollationJoin::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null RewriteCollationJoin plan");
    return plan->transform([&](const Ptr &p)->std::optional<Ptr> {
        const auto join=std::dynamic_pointer_cast<const Join>(p);if(!join || !join->condition())return {};
        const auto condition=(*join->condition())->transform([&](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
            const auto equality=std::dynamic_pointer_cast<const BinaryComparison>(e);
            if(!equality || !(dynamic_cast<const EqualTo *>(e.get()) || dynamic_cast<const EqualNullSafe *>(e.get())))return {};
            if(!dynamic_cast<const AttributeReference *>(equality->left().get()) || !dynamic_cast<const AttributeReference *>(equality->right().get()))return {};
            auto left=process(equality->left()),right=process(equality->right());
            if(left==equality->left() && right==equality->right())return e;
            return backend_->bind_equality(std::dynamic_pointer_cast<const BinaryComparison>(equality->with_new_children({left,right})));
        });
        if(condition->fast_equals(**join->condition()))return p;
        return std::make_shared<Join>(join->left(),join->right(),join->join_type(),condition,join->hint());
    });
}
} // namespace cspark::catalyst
