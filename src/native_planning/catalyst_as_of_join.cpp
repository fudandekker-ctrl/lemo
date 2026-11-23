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
#include "cspark/native_planning/catalyst_as_of_join.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
namespace cspark {
namespace c=catalyst;
c::Expression::Ptr NativeAsOfJoinBackend::add(c::Expression::Ptr l,c::Expression::Ptr r) const {
    return bind_native_binary_arithmetic(*owner_,std::make_shared<c::Add>(std::move(l),std::move(r)));
}
c::Expression::Ptr NativeAsOfJoinBackend::subtract(c::Expression::Ptr l,c::Expression::Ptr r) const {
    return bind_native_binary_arithmetic(*owner_,std::make_shared<c::Subtract>(std::move(l),std::move(r)));
}
c::Expression::Ptr NativeAsOfJoinBackend::default_value(const c::Expression::Ptr &e) const {
    if(!e || !e->resolved() || !e->data_type().IsNumeric())
        throw std::invalid_argument("AsOfJoin native default tolerance currently requires a resolved numeric type");
    return std::make_shared<c::Literal>(duckdb::Value::Numeric(e->data_type(),int64_t(0)),e->type_annotations());
}
c::Expression::Ptr NativeAsOfJoinBackend::create_struct(const c::LogicalPlan::Attributes &output) const {
    c::Expression::Children fields;
    for(const auto &a:output) {
        fields.push_back(std::make_shared<c::Literal>(duckdb::Value(a->name())));
        fields.push_back(a);
    }
    CatalystExpressionCompiler compiler(*owner_,c::AttributeSeq(output));
    return compiler.bind_named_struct(std::make_shared<c::CreateNamedStruct>(std::move(fields)));
}
std::shared_ptr<const c::AggregateFunction> NativeAsOfJoinBackend::min_by(c::Expression::Ptr value,c::Expression::Ptr order) const {
    return bind_native_min_by(*owner_,std::move(value),std::move(order));
}
} // namespace cspark

namespace cspark {
std::shared_ptr<const catalyst::AsOfJoin> NativeAsOfJoinBackend::bind(const std::shared_ptr<const catalyst::AsOfJoin> &plan) const {
    if(!plan)throw std::invalid_argument("null AsOfJoin binding input");
    auto input=plan->left()->output();const auto right=plan->right()->output();input.insert(input.end(),right.begin(),right.end());
    CatalystExpressionCompiler compiler(*owner_,catalyst::AttributeSeq(input));
    auto bound=std::dynamic_pointer_cast<const catalyst::AsOfJoin>(plan->transform_expressions_up(
        [&](const catalyst::Expression::Ptr &e)->std::optional<catalyst::Expression::Ptr> {
            if(const auto comparison=std::dynamic_pointer_cast<const catalyst::BinaryComparison>(e))return compiler.bind_comparison(comparison);
            return {};
        }));
    const auto assertion=bound->tolerance_assertion();
    if(!assertion || !(*assertion)->foldable())return bound;
    auto value=compiler.evaluate_constant(*assertion);
    if(value.type()!=duckdb::LogicalType::BOOLEAN)throw std::invalid_argument("AsOfJoin tolerance assertion must return BOOLEAN");
    auto folded=std::make_shared<catalyst::Literal>(std::move(value),(*assertion)->type_annotations());
    return std::dynamic_pointer_cast<const catalyst::AsOfJoin>(bound->map_expressions([&](const catalyst::Expression::Ptr &e)->catalyst::Expression::Ptr {
        return e==*assertion ? catalyst::Expression::Ptr(folded) : e;
    }));
}
} // namespace cspark
